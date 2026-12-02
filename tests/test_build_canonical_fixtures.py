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

REPO_ROOT = Path(__file__).resolve().parent.parent
HAPPY_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "sim_engine" / "happy" / "output"
SCRIPT = REPO_ROOT / "scripts" / "build_canonical_fixtures.py"
EVALUATE_SCRIPT = REPO_ROOT / "scripts" / "evaluate_detection.py"
CANONICAL_DIR = REPO_ROOT / "data" / "processed" / "canonical"


class TestBuildCanonicalFixtures:
    def test_script_exists(self):
        assert SCRIPT.is_file(), f"Build script not found at {SCRIPT}"

    def test_produces_metrics_parquet(self, tmp_path: Path):
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--sim-output-root", str(HAPPY_FIXTURE),
                "--output-dir", str(tmp_path),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
        )
        assert result.returncode == 0, (
            f"Script exited {result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        metrics_path = tmp_path / "store_daily_metrics.parquet"
        assert metrics_path.is_file()

    def test_produces_anomaly_flags_parquet(self, tmp_path: Path):
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--sim-output-root", str(HAPPY_FIXTURE),
                "--output-dir", str(tmp_path),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
        )
        assert result.returncode == 0, (
            f"Script exited {result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        flags_path = tmp_path / "anomaly_flags.parquet"
        assert flags_path.is_file()

    def test_produces_dim_stores_parquet(self, tmp_path: Path):
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--sim-output-root", str(HAPPY_FIXTURE),
                "--output-dir", str(tmp_path),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
        )
        assert result.returncode == 0, (
            f"Script exited {result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        dim_stores_path = tmp_path / "dim_stores.parquet"
        assert dim_stores_path.is_file()
        df = pd.read_parquet(dim_stores_path)
        assert len(df) == 8

    def test_metrics_parquet_has_expected_shape(self, tmp_path: Path):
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
        df = pd.read_parquet(tmp_path / "store_daily_metrics.parquet")
        # The happy fixture has 24 rows (3 dates x 8 stores)
        assert len(df) == 24
        # Key columns of the store_daily_metrics schema
        assert "date" in df.columns
        assert "store_id" in df.columns
        assert "total_sales" in df.columns
        assert "labor_cost_pct" in df.columns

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
        if not flags.is_file() or not metrics.is_file():
            import pytest
            pytest.skip("canonical parquets not present")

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
        if not committed.is_file():
            import pytest
            pytest.skip("detection_quality.json not present in canonical/")
        report = json.loads(committed.read_text(encoding="utf-8"))
        assert "global" in report and "recall" in report["global"]
        assert "false_positive_rate" in report
        assert isinstance(report["by_anomaly_type"], dict)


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
        assert "Regression floor, scored rules only" in text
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
        import pytest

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
        assert "Regression floor on the holdout" in module.render_report(report)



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


class TestBuildWithHoldout:
    def _run(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True, text=True, cwd=str(REPO_ROOT),
        )

    def test_holdout_adds_a_block_and_leaves_the_parquets_unchanged(self, tmp_path: Path):
        training = _tree_with_log(
            HAPPY_FIXTURE, tmp_path / "train",
            "2024-06-16,2,3,integrity_breach,net_sales adjusted by +80.00",
        )
        holdout = _tree_with_log(
            HAPPY_FIXTURE, tmp_path / "hold",
            "2024-06-16,5,1,missing_department,Department 1 row omitted",
        )
        plain, with_holdout = tmp_path / "plain", tmp_path / "with_holdout"
        assert self._run("--sim-output-root", str(training),
                         "--output-dir", str(plain)).returncode == 0
        result = self._run(
            "--sim-output-root", str(training), "--output-dir", str(with_holdout),
            "--training-seed", "42",
            "--holdout-sim-output-root", str(holdout), "--holdout-seed", "43",
        )
        assert result.returncode in (0,), result.stderr
        for name in ("store_daily_metrics.parquet", "department_daily_metrics.parquet",
                     "dim_stores.parquet", "anomaly_flags.parquet"):
            assert (plain / name).read_bytes() == (with_holdout / name).read_bytes(), name
        assert sorted(p.name for p in with_holdout.iterdir()) == sorted(
            p.name for p in plain.iterdir()
        )
        report = json.loads((with_holdout / "detection_quality.json").read_text("utf-8"))
        assert report["holdout"]["seed"] == 43
        assert report["holdout"]["global"]["injected_pairs"] == 1
        # Each dataset is scored against its own log only.
        assert list(report["holdout"]["by_anomaly_type"]) == ["missing_department"]
        assert list(report["by_anomaly_type"]) == ["integrity_breach"]
        assert report["global"]["injected_pairs"] == 1

    def test_holdout_root_needs_both_seeds(self, tmp_path: Path):
        result = self._run(
            "--sim-output-root", str(HAPPY_FIXTURE), "--output-dir", str(tmp_path / "o"),
            "--holdout-sim-output-root", str(HAPPY_FIXTURE),
        )
        assert result.returncode == 2
        assert "--holdout-seed" in result.stderr
