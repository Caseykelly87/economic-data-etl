"""Tests for scripts/build_canonical_fixtures.py.

The script wraps sim_cli + detect_cli, then invokes evaluate_detection
to write detection_quality.json. These tests verify both that the
parquets land at the expected paths when run against a sim engine
output tree (the 24-row happy fixture is used as input) and that the
detection_quality.json shape the downstream API and portal depend on
stays pinned.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
HAPPY_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "sim_engine" / "happy" / "output"
SCRIPT = REPO_ROOT / "scripts" / "build_canonical_fixtures.py"
EVALUATE_SCRIPT = REPO_ROOT / "scripts" / "evaluate_detection.py"
CANONICAL_DIR = REPO_ROOT / "data" / "processed" / "canonical"


class TestBuildCanonicalFixtures:
    def test_published_files_hold_every_input_store_day(self, tmp_path: Path):
        """The build publishes the store metrics of every store-day in the
        sim tree, with the tree's sales, and the store dimension of every
        store: 3 dates x 8 stores in the happy fixture."""
        subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--sim-output-root", str(HAPPY_FIXTURE),
                "--output-dir", str(tmp_path),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
            check=True,
        )
        summaries = sorted(HAPPY_FIXTURE.glob("daily/*/*/*/store_summary.csv"))
        source = pd.concat(pd.read_csv(path) for path in summaries)
        df = pd.read_parquet(tmp_path / "store_daily_metrics.parquet")
        assert len(df) == len(source) == 24
        assert df["total_sales"].sum() == pytest.approx(source["net_sales_total"].sum())
        assert df.groupby("store_id").size().to_dict() == {s: 3 for s in range(1, 9)}
        assert sorted(pd.read_parquet(tmp_path / "dim_stores.parquet")["store_id"]) == list(
            range(1, 9)
        )

    def test_byte_identical_repeat_runs(self, tmp_path: Path):
        """Running the script twice against the same input produces
        byte-identical parquets. The committed canonical fixtures depend
        on this property."""
        out_a = tmp_path / "run_a"
        out_b = tmp_path / "run_b"
        for out in (out_a, out_b):
            subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--sim-output-root", str(HAPPY_FIXTURE),
                    "--output-dir", str(out),
                ],
                capture_output=True,
                text=True,
                cwd=str(REPO_ROOT),
                check=True,
            )
        assert (out_a / "store_daily_metrics.parquet").read_bytes() == (
            out_b / "store_daily_metrics.parquet"
        ).read_bytes()
        assert (out_a / "anomaly_flags.parquet").read_bytes() == (
            out_b / "anomaly_flags.parquet"
        ).read_bytes()

    def test_nonexistent_input_root_exits_nonzero(self, tmp_path: Path):
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--sim-output-root", str(tmp_path / "does_not_exist"),
                "--output-dir", str(tmp_path / "out"),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
        )
        assert result.returncode != 0


class TestAtomicPublish:
    """The output folder only ever holds files from one complete run."""

    @staticmethod
    def _build(
        out: Path, rules_path: Path | None = None, sim_root: Path = HAPPY_FIXTURE,
    ) -> subprocess.CompletedProcess:
        cmd = [sys.executable, str(SCRIPT), "--sim-output-root", str(sim_root),
               "--output-dir", str(out)]
        if rules_path is not None:
            cmd += ["--rules-path", str(rules_path)]
        return subprocess.run(cmd, capture_output=True, text=True, cwd=str(REPO_ROOT))

    @staticmethod
    def _snapshot(out: Path) -> dict[str, bytes]:
        return {p.name: p.read_bytes() for p in out.iterdir()}

    def test_failed_step_leaves_existing_files_unchanged(self, tmp_path: Path):
        out = tmp_path / "canonical"
        assert self._build(out).returncode == 0
        (out / "detection_quality.json").write_text("{}", encoding="utf-8")
        before = self._snapshot(out)

        # A changed sim tree, so sim_cli produces different bytes into
        # staging; then detect_cli fails on a broken rules file.
        import shutil

        changed = tmp_path / "changed_sim"
        shutil.copytree(HAPPY_FIXTURE, changed)
        summary = changed / "daily" / "2024" / "06" / "15" / "store_summary.csv"
        summary.write_text(
            summary.read_text(encoding="utf-8").replace(",87400.00,", ",87401.00,"),
            encoding="utf-8",
        )
        bad_rules = tmp_path / "bad.yaml"
        bad_rules.write_text("severity: {}\n", encoding="utf-8")
        result = self._build(out, rules_path=bad_rules, sim_root=changed)

        assert result.returncode != 0
        assert "detect_cli failed" in result.stderr
        assert self._snapshot(out) == before
        assert not any(p.name.startswith(".staging-") for p in out.iterdir())

    def test_success_leaves_only_the_canonical_files(self, tmp_path: Path):
        out = tmp_path / "canonical"
        assert self._build(out).returncode == 0
        assert sorted(p.name for p in out.iterdir()) == [
            "anomaly_flags.parquet",
            "department_daily_metrics.parquet",
            "dim_stores.parquet",
            "store_daily_metrics.parquet",
        ]

    def test_stale_detection_quality_is_removed_when_tree_has_no_logs(
        self, tmp_path: Path,
    ):
        # The happy fixture has no anomaly logs, so a detection_quality.json
        # left from another dataset would sit beside parquets it does not
        # describe.
        out = tmp_path / "canonical"
        out.mkdir()
        (out / "detection_quality.json").write_text("{}", encoding="utf-8")
        result = self._build(out)
        assert result.returncode == 0
        assert not (out / "detection_quality.json").exists()


class TestDetectionQualityJsonShape:
    """Pin the detection_quality.json shape contract.

    Structural: the API endpoint and portal page in the downstream
    repos parse this JSON by key. Changing the shape silently would
    break them. Running evaluate_detection against the committed
    canonical parquets and asserting key presence keeps the contract
    visible in this repo's test suite.
    """

    def _synthetic_anomaly_log(
        self, metrics_path: Path, destination: Path
    ) -> None:
        """Write a tiny anomaly_log.csv whose (date, store_id) pairs
        are real rows from the metrics parquet. Keeps the test
        independent of any external sim engine output tree while
        still exercising the full evaluate_detection code path."""
        metrics = pd.read_parquet(metrics_path)
        sample = metrics[["date", "store_id"]].head(3).copy()
        sample["date_key"] = sample["date"].astype(str)
        sample["department_id"] = 1
        sample["anomaly_type"] = "missing_department"
        sample["description"] = "synthetic test row"
        sample[
            ["date_key", "store_id", "department_id",
             "anomaly_type", "description"]
        ].to_csv(destination, index=False)

    def test_evaluate_detection_writes_expected_shape(self, tmp_path: Path):
        """Structural: detection_quality.json carries the keys the API
        and portal read. If this fails, downstream consumers break."""
        flags = CANONICAL_DIR / "anomaly_flags.parquet"
        metrics = CANONICAL_DIR / "store_daily_metrics.parquet"
        anomaly_log = tmp_path / "anomaly_log.csv"
        self._synthetic_anomaly_log(metrics, anomaly_log)

        output_path = tmp_path / "detection_quality.json"
        result = subprocess.run(
            [
                sys.executable, str(EVALUATE_SCRIPT),
                "--flags-path", str(flags),
                "--metrics-path", str(metrics),
                "--anomaly-log-path", str(anomaly_log),
                "--output-path", str(output_path),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
        )
        # The contract verdict may PASS or FAIL depending on the
        # synthetic log; either is allowed here. What matters is that
        # the JSON exists and has the agreed shape.
        assert output_path.is_file(), (
            f"detection_quality.json was not written.\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )

        report = json.loads(output_path.read_text(encoding="utf-8"))
        expected_top_level = {
            "global", "by_anomaly_type", "false_positive_rate",
            "false_positives", "negative_universe", "flag_rate",
            "total_flags", "total_metric_rows",
        }
        expected_top_level |= {
            "scored_rules", "unscored_rules", "unlabelled_outlier_store_days", "scope",
        }
        assert expected_top_level.issubset(report.keys()), (
            f"missing top-level keys: {expected_top_level - set(report.keys())}"
        )

        assert {"injected_pairs", "matched_pairs", "recall"}.issubset(
            report["global"].keys()
        )
        assert isinstance(report["global"]["recall"], (int, float))
        assert isinstance(report["false_positive_rate"], (int, float))
        assert isinstance(report["by_anomaly_type"], dict)
        assert report["by_anomaly_type"], (
            "expected at least one by_anomaly_type entry"
        )
        for atype, stats in report["by_anomaly_type"].items():
            assert {"injected", "matched", "recall"}.issubset(stats.keys()), (
                f"by_anomaly_type[{atype!r}] missing required keys"
            )

    def test_committed_detection_quality_json_parses(self):
        """Structural: the committed artifact in data/processed/canonical
        stays parseable and carries the contract keys downstream consumers
        read. Catches accidental hand-edits or stale commits."""
        committed = CANONICAL_DIR / "detection_quality.json"
        report = json.loads(committed.read_text(encoding="utf-8"))
        assert "global" in report and "recall" in report["global"]
        assert "false_positive_rate" in report
        assert isinstance(report["by_anomaly_type"], dict)

    def test_committed_report_carries_floors_and_both_holdouts(self):
        """The API and portal read the verdict from floor_checks and show
        the time-based holdout, so the committed report must carry them."""
        report = json.loads(
            (CANONICAL_DIR / "detection_quality.json").read_text(encoding="utf-8")
        )
        assert report["floors"]["blocking_data_sets"] == ["training", "holdout"]
        checks = report["floor_checks"]
        assert list(checks) == ["training", "holdout", "time_holdout"]
        assert checks["training"]["passes"] and checks["holdout"]["passes"]
        assert checks["training"]["blocks_build"] and checks["holdout"]["blocks_build"]
        assert checks["time_holdout"]["blocks_build"] is False
        assert report["holdout"]["seed"] == 43
        time_holdout = report["time_holdout"]
        assert time_holdout["seed"] == report["scope"]["training_seed"] == 42
        assert time_holdout["window"] == {"start": "2026-12-01", "end": "2027-11-30"}
        assert time_holdout["fitted_through"] == "2026-11-30"
        assert time_holdout["thresholds_refit"] is False
        assert "2026-11-30" in report["scope"]["limits"]


class TestEvaluateDetectionScoring:
    """Business rules for the scoring itself, on hand-built inputs."""

    @staticmethod
    def _score(flag_rows, metric_pairs, log_rows):
        import importlib.util

        spec = importlib.util.spec_from_file_location("evaluate_detection", EVALUATE_SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        from datetime import date

        flags = pd.DataFrame(
            [{"date": date.fromisoformat(d), "store_id": s, "rule_id": r}
             for d, s, r in flag_rows],
            columns=["date", "store_id", "rule_id"],
        )
        metrics = pd.DataFrame(
            [{"date": date.fromisoformat(d), "store_id": s} for d, s in metric_pairs]
        )
        log = pd.DataFrame(
            [{"date": date.fromisoformat(d), "store_id": s, "anomaly_type": t}
             for d, s, t in log_rows]
        )
        log["store_id"] = log["store_id"].astype("Int64")
        return module, module.compute_metrics(flags, metrics, log)

    def test_scored_rules_are_judged_only_on_their_target_types(self):
        days = [("2024-01-01", 1), ("2024-01-01", 2), ("2024-01-02", 1), ("2024-01-02", 2)]
        _, report = self._score(
            flag_rows=[
                ("2024-01-01", 1, "department_coverage"),        # target type: TP
                ("2024-01-01", 2, "department_reconciliation"),  # target type: TP
                ("2024-01-01", 1, "department_reconciliation"),  # injected, other type
                ("2024-01-02", 2, "gross_margin_band"),          # clean: FP
            ],
            metric_pairs=days,
            log_rows=[("2024-01-01", 1, "missing_department"),
                      ("2024-01-01", 2, "integrity_breach")],
        )
        coverage = report["scored_rules"]["department_coverage"]
        assert coverage["target_store_days"] == 1
        assert coverage["true_positives"] == 1
        assert coverage["recall"] == 1.0
        recon = report["scored_rules"]["department_reconciliation"]
        assert recon["true_positives"] == 1
        assert recon["other_injected_store_days"] == 1
        assert recon["false_positives"] == 0
        margin = report["scored_rules"]["gross_margin_band"]
        assert margin["target_store_days"] == 0
        assert margin["false_positives"] == 1
        assert report["global"]["recall"] == 1.0
        assert report["false_positives"] == 1
        assert report["negative_universe"] == 2

    def test_by_type_recall_counts_only_the_rules_that_target_the_type(self):
        """An integrity breach caught only by department_coverage (whose
        targets are missing and duplicated departments) is not a match for
        integrity_breach. Global recall still counts any scored rule."""
        _, report = self._score(
            flag_rows=[
                ("2024-01-01", 1, "department_coverage"),
                ("2024-01-01", 2, "department_reconciliation"),
            ],
            metric_pairs=[("2024-01-01", 1), ("2024-01-01", 2)],
            log_rows=[("2024-01-01", 1, "integrity_breach"),
                      ("2024-01-01", 2, "integrity_breach")],
        )
        breach = report["by_anomaly_type"]["integrity_breach"]
        assert (breach["injected"], breach["matched"], breach["recall"]) == (2, 1, 0.5)
        assert report["global"]["matched_pairs"] == 2

    def test_value_rule_flags_are_counted_but_never_scored(self):
        """A value rule landing on an injected day must not raise the
        scored recall, and its clean-day flags must not raise the scored
        false-positive rate; they are reported as unlabelled outliers."""
        _, report = self._score(
            flag_rows=[
                ("2024-01-01", 1, "revenue_zscore_28d"),   # injected day
                ("2024-01-02", 1, "transactions_band"),    # clean day
            ],
            metric_pairs=[("2024-01-01", 1), ("2024-01-02", 1)],
            log_rows=[("2024-01-01", 1, "missing_department")],
        )
        assert report["global"]["recall"] == 0.0
        assert report["false_positive_rate"] == 0.0
        z = report["unscored_rules"]["revenue_zscore_28d"]
        assert (z["flagged_store_days"], z["on_injected_store_days"]) == (1, 1)
        t = report["unscored_rules"]["transactions_band"]
        assert (t["flagged_store_days"], t["on_clean_store_days"]) == (1, 1)
        assert report["unscored_rules"]["revenue_band"]["flagged_store_days"] == 0
        assert report["unlabelled_outlier_store_days"] == 1
        assert report["scope"]["unscored_rule_ids"] == [
            "revenue_band", "labor_pct_band", "avg_ticket_band",
            "transactions_band", "yoy_comp", "revenue_zscore_28d",
        ]

    def test_json_and_report_say_thresholds_came_from_this_data(self):
        """The API and portal read the JSON, so the caveat has to be in it,
        and the printed report repeats the same sentence."""
        module, report = self._score(
            flag_rows=[("2024-01-01", 1, "department_coverage")],
            metric_pairs=[("2024-01-01", 1), ("2024-01-02", 1)],
            log_rows=[("2024-01-01", 1, "missing_department")],
        )
        scope = report["scope"]
        assert scope["thresholds_derived_from_this_data"] is True
        assert "same labelled" in scope["limits"]
        assert "not an estimate of accuracy" in scope["limits"]
        assert scope["limits"] in module.render_report(report)

    def test_report_text_separates_the_groups_and_scopes_the_floor(self):
        module, report = self._score(
            flag_rows=[("2024-01-01", 1, "department_coverage")],
            metric_pairs=[("2024-01-01", 1), ("2024-01-02", 1)],
            log_rows=[("2024-01-01", 1, "missing_department")],
        )
        text = module.render_report(report)
        assert "Rules scored against injected anomalies:" in text
        assert "Rules with nothing to score against" in text
        assert "Per-rule floors:" in text
        assert "Floors on training (blocks the build): holds" in text
        assert "PASS" not in text
        assert "\u2014" not in text and "\u2013" not in text


def _load_evaluate_module():
    import importlib.util

    spec = importlib.util.spec_from_file_location("evaluate_detection", EVALUATE_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _frames(flag_rows, metric_pairs, log_rows):
    from datetime import date

    flags = pd.DataFrame(
        [{"date": date.fromisoformat(d), "store_id": s, "rule_id": r}
         for d, s, r in flag_rows],
        columns=["date", "store_id", "rule_id"],
    )
    metrics = pd.DataFrame(
        [{"date": date.fromisoformat(d), "store_id": s} for d, s in metric_pairs]
    )
    log = pd.DataFrame(
        [{"date": date.fromisoformat(d), "store_id": s, "anomaly_type": t}
         for d, s, t in log_rows],
        columns=["date", "store_id", "anomaly_type"],
    )
    log["store_id"] = log["store_id"].astype("Int64")
    return flags, metrics, log


_TWO_DAYS = [("2024-01-01", 1), ("2024-01-02", 1)]


class TestHoldoutEvaluation:
    """Thresholds are fitted on the training seed. A second seed, never used
    for fitting, is scored against its own injection log with the same rules
    config, so the holdout figures say how the fitted thresholds carry over."""

    def _training(self, module):
        return module.compute_metrics(*_frames(
            [("2024-01-01", 1, "department_coverage")],
            _TWO_DAYS,
            [("2024-01-01", 1, "missing_department")],
        ))

    def test_holdout_is_scored_against_its_own_log(self):
        module = _load_evaluate_module()
        # Holdout: the injected day is 01-02, the rule fired on 01-01.
        holdout = module.compute_holdout(
            *_frames(
                [("2024-01-01", 1, "department_coverage")],
                _TWO_DAYS,
                [("2024-01-02", 1, "missing_department")],
            ),
            seed=7,
        )
        assert holdout["seed"] == 7
        assert holdout["window"] == {"start": "2024-01-01", "end": "2024-01-02"}
        assert holdout["thresholds_refit"] is False
        coverage = holdout["scored_rules"]["department_coverage"]
        assert (coverage["true_positives"], coverage["target_store_days"]) == (0, 1)
        assert coverage["false_positives"] == 1
        assert holdout["global"]["recall"] == 0.0
        assert holdout["false_positive_rate"] == 1.0
        assert "scope" not in holdout

    def test_holdout_counts_unscored_flags_as_unlabelled(self):
        module = _load_evaluate_module()
        holdout = module.compute_holdout(
            *_frames(
                [("2024-01-02", 1, "revenue_band")],
                _TWO_DAYS,
                [("2024-01-01", 1, "integrity_breach")],
            ),
            seed=7,
        )
        band = holdout["unscored_rules"]["revenue_band"]
        assert (band["flagged_store_days"], band["on_clean_store_days"]) == (1, 1)
        assert holdout["unlabelled_outlier_store_days"] == 1

    def test_attaching_a_holdout_leaves_the_training_figures_alone(self):
        module = _load_evaluate_module()
        training = self._training(module)
        before = json.loads(json.dumps(training))
        holdout = module.compute_holdout(
            *_frames([], _TWO_DAYS, [("2024-01-02", 1, "integrity_breach")]), seed=7,
        )
        report = module.attach_holdout(training, holdout, training_seed=42)
        for key, value in before.items():
            if key != "scope":
                assert report[key] == value, key
        assert report["holdout"] is holdout

    def test_scope_says_fitted_on_training_and_reported_on_both(self):
        module = _load_evaluate_module()
        training = self._training(module)
        holdout = module.compute_holdout(
            *_frames([], _TWO_DAYS, [("2024-01-02", 1, "integrity_breach")]), seed=7,
        )
        report = module.attach_holdout(training, holdout, training_seed=42)
        scope = report["scope"]
        assert scope["thresholds_derived_from_this_data"] is True
        assert scope["training_seed"] == 42
        assert "training seed" in scope["limits"]
        assert "holdout" in scope["limits"]
        assert "not an estimate of accuracy" in scope["limits"]
        assert "does not test other anomaly types" in scope["limits"]
        text = module.render_report(report)
        assert scope["limits"] in text
        assert "Holdout, seed 7" in text

    def test_holdout_must_cover_the_training_window(self):
        module = _load_evaluate_module()
        training = self._training(module)
        holdout = module.compute_holdout(
            *_frames([], [("2024-01-01", 1)], []), seed=7,
        )
        with pytest.raises(ValueError, match="window"):
            module.attach_holdout(training, holdout, training_seed=42)

    def test_floor_is_checked_on_the_holdout_too(self):
        module = _load_evaluate_module()
        training = self._training(module)
        assert module.floor_holds(training)
        holdout = module.compute_holdout(
            *_frames([], _TWO_DAYS, [("2024-01-02", 1, "integrity_breach")]), seed=7,
        )
        report = module.attach_holdout(training, holdout, training_seed=42)
        assert not module.floor_holds(report)
        text = module.render_report(report)
        assert "Floors on holdout (blocks the build): BROKEN" in text
        assert "department_reconciliation recall 0 < 0.99" in text



def _tree_with_log(source: Path, destination: Path, log_line: str) -> Path:
    """Copy a sim fixture tree and add one anomaly_log.csv day file."""
    import shutil

    shutil.copytree(source, destination)
    day = destination / "daily" / "2024" / "06" / "16"
    (day / "anomaly_log.csv").write_text(
        "date_key,store_id,department_id,anomaly_type,description\n" + log_line + "\n",
        encoding="utf-8",
    )
    return destination


# The happy fixture has two departments per store-day, so the department
# rules flag every one of its 24 store-days. A log that labels every
# store-day with a type each of those rules targets leaves no clean day and
# a recall of 1, so the per-rule floors hold and the build publishes.
_HAPPY_DAYS = ("2024-06-15", "2024-06-16", "2024-06-17")


def _tree_with_full_log(
    source: Path, destination: Path, types: tuple[str, ...],
    days: tuple[str, ...] = _HAPPY_DAYS,
) -> Path:
    import shutil

    shutil.copytree(source, destination)
    for day in days:
        y, m, d = day.split("-")
        lines = [
            f"{day},{store},1,{atype},synthetic"
            for store in range(1, 9) for atype in types
        ]
        (destination / "daily" / y / m / d / "anomaly_log.csv").write_text(
            "date_key,store_id,department_id,anomaly_type,description\n"
            + "\n".join(lines) + "\n",
            encoding="utf-8",
        )
    return destination


_PARQUETS = ("store_daily_metrics.parquet", "department_daily_metrics.parquet",
             "dim_stores.parquet", "anomaly_flags.parquet")


class TestBuildWithHoldout:
    def _run(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True, text=True, cwd=str(REPO_ROOT),
        )

    def test_holdout_adds_a_block_and_leaves_the_parquets_unchanged(self, tmp_path: Path):
        training = _tree_with_full_log(
            HAPPY_FIXTURE, tmp_path / "train", ("missing_department", "integrity_breach"),
        )
        holdout = _tree_with_full_log(
            HAPPY_FIXTURE, tmp_path / "hold", ("duplicate_row", "integrity_breach"),
        )
        plain, with_holdout = tmp_path / "plain", tmp_path / "with_holdout"
        result = self._run("--sim-output-root", str(training), "--output-dir", str(plain))
        assert result.returncode == 0, result.stderr
        result = self._run(
            "--sim-output-root", str(training), "--output-dir", str(with_holdout),
            "--training-seed", "42",
            "--holdout-sim-output-root", str(holdout), "--holdout-seed", "43",
        )
        assert result.returncode == 0, result.stderr
        for name in _PARQUETS:
            assert (plain / name).read_bytes() == (with_holdout / name).read_bytes(), name
        assert sorted(p.name for p in with_holdout.iterdir()) == sorted(
            p.name for p in plain.iterdir()
        )
        report = json.loads((with_holdout / "detection_quality.json").read_text("utf-8"))
        assert report["holdout"]["seed"] == 43
        assert report["holdout"]["global"]["injected_pairs"] == 24
        # Each dataset is scored against its own log only.
        assert list(report["holdout"]["by_anomaly_type"]) == [
            "duplicate_row", "integrity_breach",
        ]
        assert list(report["by_anomaly_type"]) == ["integrity_breach", "missing_department"]
        assert list(report["floor_checks"]) == ["training", "holdout"]

    def test_holdout_root_needs_both_seeds(self, tmp_path: Path):
        result = self._run(
            "--sim-output-root", str(HAPPY_FIXTURE), "--output-dir", str(tmp_path / "o"),
            "--holdout-sim-output-root", str(HAPPY_FIXTURE),
        )
        assert result.returncode == 2
        assert "--holdout-seed" in result.stderr

    def test_a_floor_broken_on_training_fails_and_publishes_nothing(self, tmp_path: Path):
        """Every store-day is flagged but only one is labelled, so the
        department rules' false-positive rates break their floors."""
        out = tmp_path / "out"
        out.mkdir()
        (out / "detection_quality.json").write_text("{}", encoding="utf-8")
        training = _tree_with_log(
            HAPPY_FIXTURE, tmp_path / "train",
            "2024-06-16,2,3,integrity_breach,net_sales adjusted by +80.00",
        )
        result = self._run("--sim-output-root", str(training), "--output-dir", str(out))
        assert result.returncode == 4
        assert "Floors on training (blocks the build): BROKEN" in result.stderr
        assert "existing files left unchanged" in result.stderr
        assert sorted(p.name for p in out.iterdir()) == ["detection_quality.json"]
        assert (out / "detection_quality.json").read_text(encoding="utf-8") == "{}"

    def test_a_floor_broken_on_the_seed_holdout_fails_too(self, tmp_path: Path):
        training = _tree_with_full_log(
            HAPPY_FIXTURE, tmp_path / "train", ("missing_department", "integrity_breach"),
        )
        holdout = _tree_with_log(
            HAPPY_FIXTURE, tmp_path / "hold",
            "2024-06-16,5,1,missing_department,Department 1 row omitted",
        )
        result = self._run(
            "--sim-output-root", str(training), "--output-dir", str(tmp_path / "out"),
            "--training-seed", "42",
            "--holdout-sim-output-root", str(holdout), "--holdout-seed", "43",
        )
        assert result.returncode == 4
        assert "Floors on holdout (blocks the build): BROKEN" in result.stderr
        assert not (tmp_path / "out" / "anomaly_flags.parquet").exists()


def _training_tree_through(source: Path, destination: Path, last_day: str) -> Path:
    """A copy of a sim tree with every day after ``last_day`` removed."""
    import shutil

    shutil.copytree(source, destination)
    for day_dir in sorted((destination / "daily").glob("*/*/*")):
        if "-".join(day_dir.parts[-3:]) > last_day:
            shutil.rmtree(day_dir)
    return destination


class TestBuildWithTimeHoldout:
    """A tree generated with the training seed past the last fitted date is
    detected whole and scored on its window only."""

    def _run(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True, text=True, cwd=str(REPO_ROOT),
        )

    def _trees(self, tmp_path: Path) -> tuple[Path, Path]:
        training = _training_tree_through(
            _tree_with_full_log(
                HAPPY_FIXTURE, tmp_path / "full-train",
                ("missing_department", "integrity_breach"),
            ),
            tmp_path / "train", "2024-06-15",
        )
        # The later tree labels 06-15 and 06-16 but leaves 06-17 clean.
        later = _tree_with_full_log(
            HAPPY_FIXTURE, tmp_path / "later", ("missing_department",),
            days=("2024-06-15", "2024-06-16"),
        )
        return training, later

    def test_time_holdout_adds_a_block_scored_on_its_window(self, tmp_path: Path):
        training, later = self._trees(tmp_path)
        plain, out = tmp_path / "plain", tmp_path / "out"
        assert self._run("--sim-output-root", str(training),
                         "--output-dir", str(plain)).returncode == 0
        result = self._run(
            "--sim-output-root", str(training), "--output-dir", str(out),
            "--training-seed", "42", "--time-holdout-sim-output-root", str(later),
            "--time-holdout-start", "2024-06-16", "--time-holdout-end", "2024-06-17",
            "--fitted-through", "2024-06-15",
        )
        assert result.returncode == 0, result.stderr
        for name in _PARQUETS:
            assert (plain / name).read_bytes() == (out / name).read_bytes(), name
        report = json.loads((out / "detection_quality.json").read_text("utf-8"))
        block = report["time_holdout"]
        assert block["seed"] == 42
        assert block["window"] == {"start": "2024-06-16", "end": "2024-06-17"}
        assert block["fitted_through"] == "2024-06-15"
        assert block["thresholds_refit"] is False
        # Only the window's 16 store-days are scored, though detection ran on 24.
        assert block["total_metric_rows"] == 16
        assert block["global"]["injected_pairs"] == 8
        assert block["negative_universe"] == 8
        assert block["total_flags"] == 32
        # The department rules flag the 8 clean store-days of 06-17: shown as
        # broken, and the build still passes.
        checks = report["floor_checks"]["time_holdout"]
        assert checks["blocks_build"] is False and checks["passes"] is False
        assert checks["rules"]["department_coverage"]["false_positive_rate"] == {
            "value": 1.0, "at_most": 0.001, "passes": False,
        }
        assert "does not fail the build" in result.stderr
        assert "2024-06-15" in report["scope"]["limits"]

    def test_time_holdout_needs_its_dates_and_the_training_seed(self, tmp_path: Path):
        result = self._run(
            "--sim-output-root", str(HAPPY_FIXTURE), "--output-dir", str(tmp_path / "o"),
            "--time-holdout-sim-output-root", str(HAPPY_FIXTURE),
            "--time-holdout-start", "2024-06-16",
        )
        assert result.returncode == 2
        assert "--fitted-through" in result.stderr
        result = self._run(
            "--sim-output-root", str(HAPPY_FIXTURE), "--output-dir", str(tmp_path / "o"),
            "--fitted-through", "2024-06-15",
        )
        assert result.returncode == 2

    def test_a_window_inside_the_fitted_dates_is_refused(self, tmp_path: Path):
        training, later = self._trees(tmp_path)
        result = self._run(
            "--sim-output-root", str(training), "--output-dir", str(tmp_path / "out"),
            "--training-seed", "42", "--time-holdout-sim-output-root", str(later),
            "--time-holdout-start", "2024-06-16", "--time-holdout-end", "2024-06-17",
            "--fitted-through", "2024-06-16",
        )
        assert result.returncode == 2
        assert not (tmp_path / "out" / "anomaly_flags.parquet").exists()


class TestFloorChecks:
    """Per-rule floors, on hand-built figures."""

    def test_each_rule_is_checked_against_its_own_floor(self):
        module = _load_evaluate_module()
        report = module.compute_metrics(*_frames(
            [("2024-01-01", 1, "department_coverage"),
             ("2024-01-02", 1, "labor_pct_band")],
            _TWO_DAYS,
            [("2024-01-01", 1, "missing_department")],
        ))
        checks = module.rule_checks(report)
        coverage = checks["department_coverage"]
        assert coverage["recall"] == {"value": 1.0, "at_least": 0.99, "passes": True}
        assert coverage["false_positive_rate"] == {
            "value": 0.0, "at_most": 0.001, "passes": True,
        }
        # No margin outliers injected: recall has nothing to measure and passes.
        assert checks["gross_margin_band"]["recall"] == {
            "value": None, "at_least": 0.95, "passes": True,
        }
        # One clean store-day, flagged by the labor band: 1,000 per 1,000.
        labor = checks["labor_pct_band"]["clean_flags_per_1000"]
        assert (labor["value"], labor["at_most"], labor["passes"]) == (1000.0, 6.0, False)
        assert not module.floor_holds(report)

    def test_the_time_holdout_is_shown_but_never_blocks(self):
        module = _load_evaluate_module()
        from datetime import date

        training = module.compute_metrics(*_frames(
            [("2024-01-01", 1, "department_coverage")],
            _TWO_DAYS,
            [("2024-01-01", 1, "missing_department")],
        ))
        later = module.compute_time_holdout(
            *_frames(
                [("2024-01-03", 1, "department_coverage"),
                 ("2024-01-04", 1, "department_reconciliation")],
                [("2024-01-03", 1), ("2024-01-04", 1)],
                [("2024-01-03", 1, "missing_department")],
            ),
            seed=42, start=date(2024, 1, 3), end=date(2024, 1, 4),
            fitted_through=date(2024, 1, 2),
        )
        report = module.attach_time_holdout(training, later, training_seed=42)
        module.attach_floor_checks(report)
        assert report["floor_checks"]["time_holdout"]["passes"] is False
        assert report["floor_checks"]["time_holdout"]["blocks_build"] is False
        assert module.floor_holds(report)
        text = module.render_report(report)
        assert "Time-based holdout, seed 42, after the last fitted date 2024-01-02" in text
        assert "Floors on time holdout (shown only): BROKEN" in text

    def test_only_the_window_is_scored(self):
        module = _load_evaluate_module()
        from datetime import date

        block = module.compute_time_holdout(
            *_frames(
                [("2024-01-01", 1, "department_coverage"),
                 ("2024-01-02", 1, "department_coverage")],
                _TWO_DAYS,
                [("2024-01-01", 1, "missing_department"),
                 ("2024-01-02", 1, "missing_department")],
            ),
            seed=42, start=date(2024, 1, 2), end=date(2024, 1, 2),
            fitted_through=date(2024, 1, 1),
        )
        assert block["total_metric_rows"] == 1
        assert block["total_flags"] == 1
        assert block["global"]["injected_pairs"] == 1

    @pytest.mark.parametrize("start, end, fitted, message", [
        ("2024-01-02", "2024-01-02", "2024-01-02", "on or before"),
        ("2024-01-02", "2024-01-01", "2023-12-31", "before it starts"),
        ("2024-01-02", "2024-01-05", "2024-01-01", "cover"),
    ])
    def test_a_bad_window_is_refused(self, start, end, fitted, message):
        module = _load_evaluate_module()
        from datetime import date

        with pytest.raises(ValueError, match=message):
            module.compute_time_holdout(
                *_frames([], _TWO_DAYS, []), seed=42,
                start=date.fromisoformat(start), end=date.fromisoformat(end),
                fitted_through=date.fromisoformat(fitted),
            )

    def test_the_time_holdout_must_use_the_training_seed_and_follow_its_window(self):
        module = _load_evaluate_module()
        from datetime import date

        training = module.compute_metrics(*_frames([], _TWO_DAYS, []))
        inside = module.compute_time_holdout(
            *_frames([], _TWO_DAYS, []), seed=42,
            start=date(2024, 1, 2), end=date(2024, 1, 2), fitted_through=date(2024, 1, 1),
        )
        with pytest.raises(ValueError, match="inside the training window"):
            module.attach_time_holdout(training, inside, training_seed=42)
        with pytest.raises(ValueError, match="not the training seed"):
            module.attach_time_holdout(training, {**inside, "seed": 7}, training_seed=42)
