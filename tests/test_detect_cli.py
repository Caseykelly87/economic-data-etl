"""CLI-layer tests for src.detect_cli.

Exercises the runnable entry point against the on-disk fixtures: happy
path produces zero flags, anomalous fixture produces the expected flag
set, repeat invocations are byte-identical, and each typed failure
mode (missing input, malformed YAML, schema-broken parquet) returns
exit code 1.
"""

from __future__ import annotations

import hashlib
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src import detect_cli, sim_cli
from src.exceptions import DetectionInputError
from src.schemas import ANOMALY_FLAG_COLUMNS

# ----- helpers ----------------------------------------------------------------


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def rules_path(request):
    return Path(request.config.rootdir) / "config" / "detection_rules.yaml"


def _ingest(input_root: Path, output_dir: Path) -> Path:
    sim_cli.main(["--input-root", str(input_root), "--output-dir", str(output_dir)])
    return output_dir / sim_cli.OUTPUT_FILENAME


def _dept_rows(d: date, store_id: int, department_ids: list[int]) -> list[dict]:
    """department_daily_metrics rows for one store-day."""
    return [
        {
            "date": d,
            "store_id": store_id,
            "department_id": dept_id,
            "net_sales": 1000.0,
            "transactions": 50,
            "units_sold": 120,
            "gross_margin_pct": 0.30,
        }
        for dept_id in department_ids
    ]


def _write_detection_inputs(
    tmp_path: Path, department_rows: list[dict],
) -> tuple[Path, Path, Path]:
    """Write minimal store-metrics, dim_stores, and department-metrics
    parquets to ``tmp_path``. The single store-day sits inside every band
    so the only flags that can fire are structural ones. Returns the three
    parquet paths."""
    d = date(2024, 6, 15)
    store_metrics = pd.DataFrame({
        "date": [d],
        "store_id": pd.Series([1], dtype="int64"),
        "total_sales": [95000.0],
        "transaction_count": pd.Series([2500], dtype="int64"),
        "avg_basket_size": [38.0],
        "labor_cost_pct": [0.105],
    })
    dim_stores = pd.DataFrame({
        "store_id": pd.Series([1], dtype="int64"),
        "base_daily_revenue": [95000.0],
        "trade_area_profile": ["suburban-family"],
    })
    metrics_path = tmp_path / "store_daily_metrics.parquet"
    dim_path = tmp_path / "dim_stores.parquet"
    dept_path = tmp_path / "department_daily_metrics.parquet"
    store_metrics.to_parquet(metrics_path, index=False)
    dim_stores.to_parquet(dim_path, index=False)
    pd.DataFrame(department_rows).to_parquet(dept_path, index=False)
    (tmp_path / "promotions.csv").write_text(
        "promo_id,department_id,start_date,end_date\n", encoding="utf-8",
    )
    return metrics_path, dim_path, dept_path


# ==============================================================================
# Happy path
# ==============================================================================


def test_cli_writes_parquet_on_happy_path(tmp_path, sim_happy_root, rules_path):
    metrics_path = _ingest(sim_happy_root, tmp_path / "metrics")
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_happy_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 0
    assert (out / detect_cli.OUTPUT_FILENAME).is_file()


def test_cli_happy_fixture_produces_zero_flags(tmp_path, sim_happy_root, rules_path):
    metrics_path = _ingest(sim_happy_root, tmp_path / "metrics")
    out = tmp_path / "flags"
    detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_happy_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
    assert len(df) == 0


def test_cli_parquet_has_anomaly_flag_schema(tmp_path, sim_happy_root, rules_path):
    metrics_path = _ingest(sim_happy_root, tmp_path / "metrics")
    out = tmp_path / "flags"
    detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_happy_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
    assert tuple(df.columns) == ANOMALY_FLAG_COLUMNS


# ==============================================================================
# Anomalous path
# ==============================================================================


def test_cli_anomalous_fixture_fires_expected_rules(
    tmp_path, sim_anomalous_root, rules_path
):
    """The fixture's deliberate injections must each surface a flag.

    See tests/fixtures/sim_engine/anomalous/README.md for the per-row
    rationale; the asserts below pin the expected (date, store_id,
    rule_id) triples without locking severity bucket; severity is
    re-tested at unit grain in test_detect_rules.py.
    """
    metrics_path = _ingest(sim_anomalous_root, tmp_path / "metrics")
    out = tmp_path / "flags"
    detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_anomalous_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)

    triples = set(zip(
        df["date"].astype(str),
        df["store_id"].astype(int),
        df["rule_id"].astype(str),
    ))
    expected = {
        ("2024-06-16", 1, "revenue_band"),
        ("2024-06-16", 1, "transactions_band"),
        ("2024-06-16", 4, "labor_pct_band"),
        ("2024-06-16", 7, "transactions_band"),
        ("2024-06-16", 7, "avg_ticket_band"),
    }
    assert expected.issubset(triples), (
        f"missing expected flags: {expected - triples}"
    )


def test_cli_anomalous_fixture_no_flags_on_normal_dates(
    tmp_path, sim_anomalous_root, rules_path
):
    metrics_path = _ingest(sim_anomalous_root, tmp_path / "metrics")
    out = tmp_path / "flags"
    detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_anomalous_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
    normal_dates = df[df["date"].astype(str).isin(["2024-06-15", "2024-06-17"])]
    assert len(normal_dates) == 0


def test_cli_repeat_runs_byte_identical(tmp_path, sim_anomalous_root, rules_path):
    metrics_path = _ingest(sim_anomalous_root, tmp_path / "metrics")
    out_a = tmp_path / "flags_a"
    out_b = tmp_path / "flags_b"
    for out in (out_a, out_b):
        exit_code = detect_cli.main([
            "--metrics-path", str(metrics_path),
            "--skip-department-rules",
            "--sim-output-root", str(sim_anomalous_root),
            "--rules-path", str(rules_path),
            "--output-dir", str(out),
        ])
        assert exit_code == 0
    assert _sha256(out_a / detect_cli.OUTPUT_FILENAME) == _sha256(
        out_b / detect_cli.OUTPUT_FILENAME
    )


# ==============================================================================
# Failure modes
# ==============================================================================


def test_cli_exits_nonzero_on_missing_metrics_file(
    tmp_path, sim_happy_root, rules_path
):
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(tmp_path / "does_not_exist.parquet"),
        "--skip-department-rules",
        "--sim-output-root", str(sim_happy_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 1


def test_cli_exits_nonzero_on_malformed_yaml(
    tmp_path, sim_happy_root
):
    bad = tmp_path / "broken.yaml"
    bad.write_text("severity:\n  info_max: 1.0\n", encoding="utf-8")  # missing rules:
    metrics_path = _ingest(sim_happy_root, tmp_path / "metrics")
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_happy_root),
        "--rules-path", str(bad),
        "--output-dir", str(out),
    ])
    assert exit_code == 1


def test_cli_exits_nonzero_on_metrics_missing_required_column(
    tmp_path, sim_happy_root, rules_path
):
    """A parquet missing labor_cost_pct must not be silently accepted."""
    metrics_path = _ingest(sim_happy_root, tmp_path / "metrics")
    df = pd.read_parquet(metrics_path)
    df.drop(columns=["labor_cost_pct"]).to_parquet(metrics_path, index=False)

    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--sim-output-root", str(sim_happy_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 1


# ==============================================================================
# Structural rule: department metrics and dim_stores parquet inputs
# ==============================================================================


def test_cli_department_coverage_fires_with_department_metrics(tmp_path, rules_path):
    """--department-metrics-path drives the structural rule; a store-day
    missing a department surfaces a department_coverage flag. The run also
    exercises --dim-stores-path as the dim_stores source."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 10)))  # 9 of 10
    metrics_path, dim_path, dept_path = _write_detection_inputs(tmp_path, dept_rows)
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--department-metrics-path", str(dept_path),
        "--promotions-path", str(tmp_path / "promotions.csv"),
        "--dim-stores-path", str(dim_path),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 0
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
    assert tuple(df.columns) == ANOMALY_FLAG_COLUMNS
    structural = df[df["rule_id"] == "department_coverage"]
    assert len(structural) == 1
    assert structural["actual_value"].iloc[0] == 9.0
    assert structural["severity_level"].iloc[0] == "warning"


def test_cli_without_department_metrics_or_opt_out_is_a_usage_error(
    tmp_path, rules_path, capsys,
):
    """Leaving out --department-metrics-path must not quietly drop three
    of the nine rules: argparse rejects the call and nothing is written."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, dim_path, _ = _write_detection_inputs(tmp_path, dept_rows)
    out = tmp_path / "flags"
    with pytest.raises(SystemExit) as excinfo:
        detect_cli.main([
            "--metrics-path", str(metrics_path),
            "--dim-stores-path", str(dim_path),
            "--rules-path", str(rules_path),
            "--output-dir", str(out),
        ])
    assert excinfo.value.code == 2
    assert "--department-metrics-path" in capsys.readouterr().err
    assert not out.exists()


def test_run_without_department_metrics_or_opt_out_raises(tmp_path, rules_path):
    """The Python entry point enforces the same rule as the CLI."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, dim_path, _ = _write_detection_inputs(tmp_path, dept_rows)
    with pytest.raises(DetectionInputError) as excinfo:
        detect_cli.run(
            metrics_path, rules_path, tmp_path / "flags", dim_stores_path=dim_path,
        )
    assert excinfo.value.context["skipped_rules"] == [
        "department_coverage", "gross_margin_band", "department_reconciliation",
    ]


def test_run_without_a_dim_stores_source_raises(tmp_path, rules_path):
    """The Python entry point needs dim_stores from somewhere; without either
    source it stops before reading anything."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, _, _ = _write_detection_inputs(tmp_path, dept_rows)
    with pytest.raises(DetectionInputError, match="dim_stores"):
        detect_cli.run(
            metrics_path, rules_path, tmp_path / "flags", skip_department_rules=True,
        )
    assert not (tmp_path / "flags").exists()


def test_run_with_department_metrics_but_no_promotions_raises(tmp_path, rules_path):
    """The Python entry point refuses department metrics without the
    promotions table, with a typed error, and writes nothing."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, dim_path, dept_path = _write_detection_inputs(tmp_path, dept_rows)
    with pytest.raises(DetectionInputError, match="promotions"):
        detect_cli.run(
            metrics_path, rules_path, tmp_path / "flags",
            dim_stores_path=dim_path, department_metrics_path=dept_path,
        )
    assert not (tmp_path / "flags").exists()


def test_cli_skip_department_rules_logs_a_warning_naming_the_rules(
    tmp_path, rules_path, capsys,
):
    """The explicit opt-out runs the store-day rules only and says so."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 10)))  # would fire
    metrics_path, dim_path, _ = _write_detection_inputs(tmp_path, dept_rows)
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--dim-stores-path", str(dim_path),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 0
    logged = capsys.readouterr().out
    assert "department_rules_skipped" in logged
    for rule_id in ("department_coverage", "gross_margin_band",
                    "department_reconciliation"):
        assert rule_id in logged
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
    assert (df["rule_id"] == "department_coverage").sum() == 0


def test_cli_department_rules_without_promotions_is_a_usage_error(
    tmp_path, rules_path, capsys,
):
    """gross_margin_band judges promoted rows against their own band, so
    running the department rules without the promotions table must stop."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, dim_path, dept_path = _write_detection_inputs(tmp_path, dept_rows)
    out = tmp_path / "flags"
    with pytest.raises(SystemExit) as excinfo:
        detect_cli.main([
            "--metrics-path", str(metrics_path),
            "--department-metrics-path", str(dept_path),
            "--dim-stores-path", str(dim_path),
            "--rules-path", str(rules_path),
            "--output-dir", str(out),
        ])
    assert excinfo.value.code == 2
    assert "--promotions-path" in capsys.readouterr().err
    assert not out.exists()


def test_cli_missing_promotions_file_exits_1(tmp_path, rules_path, capsys):
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, dim_path, dept_path = _write_detection_inputs(tmp_path, dept_rows)
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--department-metrics-path", str(dept_path),
        "--promotions-path", str(tmp_path / "nope.csv"),
        "--dim-stores-path", str(dim_path),
        "--rules-path", str(rules_path),
        "--output-dir", str(tmp_path / "flags"),
    ])
    assert exit_code == 1
    assert "promotions.csv not found" in capsys.readouterr().out


def test_cli_promoted_department_is_judged_against_the_promotion_band(
    tmp_path, rules_path,
):
    """A department margin below the regular band flags on a regular day
    and does not flag when promotions.csv says it was on promotion."""
    import yaml

    cfg = yaml.safe_load(rules_path.read_text(encoding="utf-8"))
    cfg["rules"]["gross_margin_band"]["regular"] = {"center": 0.385, "half_width": 0.10}
    cfg["rules"]["gross_margin_band"]["promotion"] = {"center": 0.20, "half_width": 0.30}
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    value = 0.0                                    # below regular, inside promotion
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    dept_rows[2]["gross_margin_pct"] = value
    metrics_path, dim_path, dept_path = _write_detection_inputs(tmp_path, dept_rows)

    def run(promotions_text):
        promos = tmp_path / "promotions.csv"
        promos.write_text(promotions_text, encoding="utf-8")
        out = tmp_path / "flags"
        assert detect_cli.main([
            "--metrics-path", str(metrics_path),
            "--department-metrics-path", str(dept_path),
            "--promotions-path", str(promos),
            "--dim-stores-path", str(dim_path),
            "--rules-path", str(rules_path),
            "--output-dir", str(out),
        ]) == 0
        flags = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
        return (flags["rule_id"] == "gross_margin_band").sum()

    assert run("department_id,start_date,end_date\n") == 1
    assert run("department_id,start_date,end_date\n3,2024-06-14,2024-06-16\n") == 0


def _write_zscore_metrics(
    tmp_path: Path, store_id: int = 1,
) -> tuple[Path, Path]:
    """Write a synthetic 60-day metrics parquet and matching dim_stores
    parquet whose final day sits at ~3.5 stddevs above a stable
    alternating-value rolling baseline. Returns the two paths."""
    center, half, target_z = 1000.0, 100.0, 3.5
    pattern = [center - half if i % 2 == 0 else center + half for i in range(60)]
    window = pattern[31:59]
    mean = float(np.mean(window))
    std = float(np.std(window, ddof=1))
    pattern[59] = mean + (target_z + 1e-9) * std
    start = date(2024, 1, 1)
    metrics = pd.DataFrame([
        {
            "date": start + timedelta(days=i),
            "store_id": store_id,
            "total_sales": v,
            "transaction_count": 50,
            "avg_basket_size": v / 50.0,
            "labor_cost_pct": 0.105,
        }
        for i, v in enumerate(pattern)
    ])
    metrics["store_id"] = metrics["store_id"].astype(np.int64)
    metrics["transaction_count"] = metrics["transaction_count"].astype(np.int64)
    dim_stores = pd.DataFrame({
        "store_id": pd.Series([store_id], dtype=np.int64),
        "base_daily_revenue": [center],
        "trade_area_profile": ["suburban-family"],
    })
    metrics_path = tmp_path / "store_daily_metrics.parquet"
    dim_path = tmp_path / "dim_stores.parquet"
    metrics.to_parquet(metrics_path, index=False)
    dim_stores.to_parquet(dim_path, index=False)
    return metrics_path, dim_path


def test_cli_writes_zscore_flag_for_synthetic_anomaly(tmp_path, rules_path):
    """A 60-day metrics parquet whose last day sits ~3.5 stddevs above
    the rolling baseline produces a `revenue_zscore_28d` flag in the
    written anomaly_flags.parquet. Covers the path from CLI args
    through detect_rules through the parquet writer for the new rule.
    """
    metrics_path, dim_path = _write_zscore_metrics(tmp_path)
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--skip-department-rules",
        "--dim-stores-path", str(dim_path),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 0
    df = pd.read_parquet(out / detect_cli.OUTPUT_FILENAME)
    z_flags = df[df["rule_id"] == "revenue_zscore_28d"]
    assert len(z_flags) == 1
    flag = z_flags.iloc[0]
    assert flag["severity_level"] == "warning"
    assert flag["expected_low"] == pytest.approx(1000.0)
    assert flag["expected_high"] == pytest.approx(1000.0)


def test_cli_exits_nonzero_on_department_metrics_missing_column(tmp_path, rules_path):
    """A department parquet lacking department_id must not be silently used."""
    dept_rows = _dept_rows(date(2024, 6, 15), 1, list(range(1, 11)))
    metrics_path, dim_path, dept_path = _write_detection_inputs(tmp_path, dept_rows)
    pd.read_parquet(dept_path).drop(columns=["department_id"]).to_parquet(
        dept_path, index=False,
    )
    out = tmp_path / "flags"
    exit_code = detect_cli.main([
        "--metrics-path", str(metrics_path),
        "--department-metrics-path", str(dept_path),
        "--promotions-path", str(tmp_path / "promotions.csv"),
        "--dim-stores-path", str(dim_path),
        "--rules-path", str(rules_path),
        "--output-dir", str(out),
    ])
    assert exit_code == 1


# --- Which rules a run without --rules-path uses ---------------------------
# Bands are fitted per chain, so judging one chain's tree by another
# chain's bands gives wrong flags without any error.

CONFIG = Path(__file__).resolve().parent.parent / "config"


def _tree_naming(tmp_path: Path, chain_id: str | None) -> Path:
    root = tmp_path / (chain_id or "unnamed") / "output"
    root.mkdir(parents=True)
    if chain_id is not None:
        (root / "manifest.json").write_text(
            '{"chain_id": "%s", "chain_definition_sha256": "%s"}' % (chain_id, "0" * 64),
            encoding="utf-8",
        )
    return root


def test_a_tree_of_a_chain_with_its_own_fit_is_judged_by_it(tmp_path):
    assert detect_cli.default_rules_path(_tree_naming(tmp_path, "knot-shore")) == (
        CONFIG / "chains" / "knot-shore" / "detection_rules.yaml", None,
    )


def test_the_reference_chain_uses_the_reference_rules_as_they_are(tmp_path):
    assert detect_cli.default_rules_path(_tree_naming(tmp_path, "reference-8")) == (
        CONFIG / "detection_rules.yaml", None,
    )


@pytest.mark.parametrize(("chain_id", "reason"), [
    (None, "the sim output names no chain"),
    ("some-other-chain", "chain some-other-chain has no rules file of its own"),
])
def test_falling_back_to_the_reference_rules_says_why(tmp_path, chain_id, reason):
    assert detect_cli.default_rules_path(_tree_naming(tmp_path, chain_id)) == (
        CONFIG / "detection_rules.yaml", reason,
    )


def test_without_a_tree_no_chain_is_known(tmp_path):
    assert detect_cli.default_rules_path(None) == (
        CONFIG / "detection_rules.yaml", "no sim output tree, so no chain is known",
    )


def test_the_cli_without_rules_path_reads_the_chain_from_the_tree(
    tmp_path, sim_happy_root, monkeypatch,
):
    """End to end: the happy tree relabelled as knot-shore is judged by
    knot-shore's rules file, and the run says so."""
    import shutil

    tree = tmp_path / "tree"
    shutil.copytree(sim_happy_root, tree)
    (tree / "manifest.json").write_text(
        '{"chain_id": "knot-shore", "chain_definition_sha256": "%s"}' % ("0" * 64),
        encoding="utf-8",
    )
    metrics = _ingest(tree, tmp_path / "ingest")
    chosen = []
    real_load = detect_cli.load_rules_config
    monkeypatch.setattr(
        detect_cli, "load_rules_config", lambda p: chosen.append(p) or real_load(p),
    )
    assert detect_cli.main([
        "--metrics-path", str(metrics),
        "--sim-output-root", str(tree),
        "--skip-department-rules",
        "--output-dir", str(tmp_path / "flags"),
    ]) == 0
    assert chosen == [CONFIG / "chains" / "knot-shore" / "detection_rules.yaml"]
