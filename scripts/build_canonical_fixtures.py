"""Build the canonical files from a sim engine output tree.

Runs three steps as subprocesses: ``sim_cli`` (store, department and
dim_stores parquets), ``detect_cli`` (``anomaly_flags.parquet``) and
``scripts/evaluate_detection.py`` (``detection_quality.json``). It
regenerates ``data/processed/canonical/`` and is the command the
platform's ETL container runs.

Every step writes into a hidden staging folder inside ``--output-dir``.
Only when all steps have succeeded are the files moved over the
existing ones with ``os.replace``. A failing step leaves the existing
files exactly as they were and removes the staging folder, so the
output folder never holds a mix of old and new files from one failed
run. The staging folder sits inside the output folder so the move
stays on one filesystem, which also holds when the output folder is a
mounted volume.

With ``--holdout-sim-output-root`` and ``--holdout-seed`` it also runs
``sim_cli`` and ``detect_cli`` on a second sim tree, generated with
another seed over the same window, inside the staging folder, and passes
the result to ``evaluate_detection`` so ``detection_quality.json`` gains a
``holdout`` block. The holdout is scored with the same rules config and
its files are never published, so the four parquets are the same with or
without it.

With ``--time-holdout-sim-output-root``, ``--time-holdout-start``,
``--time-holdout-end`` and ``--fitted-through`` it does the same for a tree
generated with the training seed that runs past the last date any threshold
was fitted on. Detection runs over the whole tree, so the look-back rules
have their history, and only the window is scored: ``detection_quality.json``
gains a ``time_holdout`` block, whose floor checks are shown without failing
the build. This tree is never published either.

Usage
-----
    python scripts/build_canonical_fixtures.py \\
        --sim-output-root /path/to/sim/engine/output \\
        --output-dir data/processed/canonical/ \\
        [--training-seed 42 \\
         --holdout-sim-output-root /path/to/seed-43/output --holdout-seed 43 \\
         --time-holdout-sim-output-root /path/to/seed-42-later/output \\
         --time-holdout-start 2026-12-01 --time-holdout-end 2027-11-30 \\
         --fitted-through 2026-11-30]

Exit codes
----------
0
    All files written. detection_quality.json is written when the sim
    tree holds daily anomaly_log.csv files; otherwise any existing
    detection_quality.json is removed, because it would describe other
    data. A floor broken only on the time-based holdout is logged as a
    warning and does not fail the build.
4
    A per-rule floor broke on the training data or the seed holdout.
    The report is logged and the existing files are left unchanged.
other nonzero
    The wrapped sim_cli or detect_cli failed, or evaluate_detection
    failed in a way that prevented the JSON artifact from being
    written; their stderr is surfaced to this script's stderr.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import date
from pathlib import Path
from typing import NamedTuple

PARQUET_FILES = (
    "store_daily_metrics.parquet",
    "department_daily_metrics.parquet",
    "dim_stores.parquet",
    "anomaly_flags.parquet",
)
DETECTION_QUALITY_FILE = "detection_quality.json"
STAGING_PREFIX = ".staging-"
EXIT_FLOOR_BROKEN = 4

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
log = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="build_canonical_fixtures",
        description=(
            "Run sim_cli + detect_cli against a sim engine output tree "
            "and write the resulting canonical parquets to --output-dir."
        ),
    )
    parser.add_argument(
        "--sim-output-root",
        type=Path,
        required=True,
        help=(
            "Path to the sim engine's output/ directory. Must contain "
            "dimensions/dim_stores.csv, promotions/promotions.csv and a "
            "populated daily/{YYYY}/{MM}/{DD}/ tree."
        ),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Directory to write the four parquets and detection_quality.json into.",
    )
    parser.add_argument(
        "--rules-path",
        type=Path,
        default=None,
        help=(
            "Path to the detection rules config. Default: detect_cli's choice, the "
            "rules of the chain the sim tree's manifest names, else "
            "config/detection_rules.yaml."
        ),
    )
    parser.add_argument(
        "--training-seed",
        type=int,
        help="Seed --sim-output-root was generated with. Recorded in the report.",
    )
    parser.add_argument(
        "--holdout-sim-output-root",
        type=Path,
        help=(
            "Optional second sim output tree, same window, another seed. Scored "
            "with the same rules config; never published."
        ),
    )
    parser.add_argument(
        "--holdout-seed",
        type=int,
        help="Seed the holdout tree was generated with.",
    )
    parser.add_argument(
        "--time-holdout-sim-output-root",
        type=Path,
        help=(
            "Optional sim output tree generated with the training seed that runs "
            "past --fitted-through. Only --time-holdout-start to "
            "--time-holdout-end is scored; never published."
        ),
    )
    parser.add_argument("--time-holdout-start", type=date.fromisoformat,
                        help="First date of the time-based holdout, YYYY-MM-DD.")
    parser.add_argument("--time-holdout-end", type=date.fromisoformat,
                        help="Last date of the time-based holdout, YYYY-MM-DD.")
    parser.add_argument("--fitted-through", type=date.fromisoformat,
                        help="Last date any threshold was fitted on, YYYY-MM-DD.")
    return parser


def _check_holdout_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if args.holdout_sim_output_root is None:
        if args.holdout_seed is not None:
            parser.error("--holdout-seed needs --holdout-sim-output-root")
        return
    if args.holdout_seed is None or args.training_seed is None:
        parser.error(
            "--holdout-sim-output-root needs --holdout-seed and --training-seed"
        )


def _check_time_holdout_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace,
) -> None:
    given = (args.time_holdout_start, args.time_holdout_end, args.fitted_through)
    if args.time_holdout_sim_output_root is None:
        if any(v is not None for v in given):
            parser.error(
                "--time-holdout-start, --time-holdout-end and --fitted-through "
                "need --time-holdout-sim-output-root"
            )
        return
    if any(v is None for v in given) or args.training_seed is None:
        parser.error(
            "--time-holdout-sim-output-root needs --time-holdout-start, "
            "--time-holdout-end, --fitted-through and --training-seed"
        )


def _validate_input_root(sim_output_root: Path) -> None:
    """Fail fast if the sim engine output looks wrong."""
    if not sim_output_root.is_dir():
        log.error("sim engine output root does not exist: %s", sim_output_root)
        sys.exit(2)
    dim_stores = sim_output_root / "dimensions" / "dim_stores.csv"
    if not dim_stores.is_file():
        log.error("Expected dim_stores.csv at %s - not found", dim_stores)
        sys.exit(2)
    promotions = sim_output_root / "promotions" / "promotions.csv"
    if not promotions.is_file():
        log.error("Expected promotions.csv at %s - not found", promotions)
        sys.exit(2)
    daily = sim_output_root / "daily"
    if not daily.is_dir():
        log.error("Expected daily/ subdirectory at %s - not found", daily)
        sys.exit(2)


def run(
    sim_output_root: Path,
    output_dir: Path,
    rules_path: Path | None,
    *,
    training_seed: int | None = None,
    holdout_root: Path | None = None,
    holdout_seed: int | None = None,
    time_holdout: TimeHoldoutTree | None = None,
) -> None:
    """Build every file in a staging folder, then move them into place."""
    _validate_input_root(sim_output_root)
    if holdout_root is not None:
        _validate_input_root(holdout_root)
    if time_holdout is not None:
        _validate_input_root(time_holdout.sim_output_root)
    output_dir.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=STAGING_PREFIX, dir=output_dir))
    try:
        log.info("Step 1/4: sim_cli and detect_cli on the training tree")
        flags_path, metrics_path = _ingest_and_detect(sim_output_root, staging, rules_path)
        holdout = None
        if holdout_root is not None:
            log.info("Step 2/4: sim_cli and detect_cli on the holdout tree (seed %s)",
                     holdout_seed)
            holdout_dir = staging / "holdout"
            holdout_dir.mkdir()
            h_flags, h_metrics = _ingest_and_detect(holdout_root, holdout_dir, rules_path)
            holdout = _Holdout(holdout_root, h_flags, h_metrics, holdout_seed)
        else:
            log.info("Step 2/4: no holdout tree given; skipped")
        scored_time = None
        if time_holdout is not None:
            log.info("Step 3/4: sim_cli and detect_cli on the time-based holdout tree "
                     "(%s to %s)", time_holdout.start, time_holdout.end)
            time_dir = staging / "time-holdout"
            time_dir.mkdir()
            t_flags, t_metrics = _ingest_and_detect(
                time_holdout.sim_output_root, time_dir, rules_path,
            )
            scored_time = _ScoredTimeHoldout(time_holdout, t_flags, t_metrics)
        else:
            log.info("Step 3/4: no time-based holdout tree given; skipped")
        log.info("Step 4/4: evaluate_detection (detection_quality.json)")
        produced = _run_evaluate_detection(
            sim_output_root=sim_output_root,
            metrics_path=metrics_path,
            flags_path=flags_path,
            output_dir=staging,
            training_seed=training_seed,
            holdout=holdout,
            time_holdout=scored_time,
        )
        _publish(staging, output_dir, produced is not None)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


class _Holdout(NamedTuple):
    sim_output_root: Path
    flags_path: Path
    metrics_path: Path
    seed: int | None


class TimeHoldoutTree(NamedTuple):
    """A tree generated with the training seed past the last fitted date."""

    sim_output_root: Path
    start: date
    end: date
    fitted_through: date


class _ScoredTimeHoldout(NamedTuple):
    tree: TimeHoldoutTree
    flags_path: Path
    metrics_path: Path


def _ingest_and_detect(
    sim_output_root: Path, out: Path, rules_path: Path | None,
) -> tuple[Path, Path]:
    """Run sim_cli and detect_cli on one sim tree into ``out``. Returns the
    flags and store metrics paths. Exits non-zero on failure."""
    _run_step("sim_cli", [
        sys.executable, "-m", "src.sim_cli",
        "--input-root", str(sim_output_root),
        "--output-dir", str(out),
    ])
    metrics_path = out / "store_daily_metrics.parquet"
    department_metrics_path = out / "department_daily_metrics.parquet"
    for path in (metrics_path, department_metrics_path, out / "dim_stores.parquet"):
        _require_file(path, "sim_cli")

    rules = [] if rules_path is None else ["--rules-path", str(rules_path)]
    _run_step("detect_cli", [
        sys.executable, "-m", "src.detect_cli",
        "--metrics-path", str(metrics_path),
        "--department-metrics-path", str(department_metrics_path),
        "--promotions-path", str(sim_output_root / "promotions" / "promotions.csv"),
        "--sim-output-root", str(sim_output_root),
        *rules,
        "--output-dir", str(out),
    ])
    flags_path = out / "anomaly_flags.parquet"
    _require_file(flags_path, "detect_cli")
    return flags_path, metrics_path


def _publish(staging: Path, output_dir: Path, detection_quality: bool) -> None:
    """Move the staged files over the existing ones."""
    for name in PARQUET_FILES:
        os.replace(staging / name, output_dir / name)
        log.info("Wrote %s", output_dir / name)
    target = output_dir / DETECTION_QUALITY_FILE
    if detection_quality:
        os.replace(staging / DETECTION_QUALITY_FILE, target)
        log.info("Wrote %s", target)
    elif target.exists():
        target.unlink()
        log.warning(
            "Removed %s: this sim tree has no anomaly logs, so the old file "
            "would describe different data.",
            target,
        )


def _run_step(name: str, command: list[str]) -> None:
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        log.error("%s failed (exit %d); existing files left unchanged", name,
                  result.returncode)
        log.error("%s output:\n%s%s", name, result.stdout, result.stderr)
        sys.exit(result.returncode)
    log.info("%s output:\n%s", name, result.stdout.strip())


def _require_file(path: Path, step: str) -> None:
    if not path.is_file():
        log.error("%s reported success but %s does not exist", step, path)
        sys.exit(3)


def _run_evaluate_detection(
    sim_output_root: Path,
    metrics_path: Path,
    flags_path: Path,
    output_dir: Path,
    training_seed: int | None = None,
    holdout: _Holdout | None = None,
    time_holdout: _ScoredTimeHoldout | None = None,
) -> Path | None:
    """Aggregate the sim engine's daily anomaly_log.csv files and run
    evaluate_detection.py, writing detection_quality.json into output_dir.

    Returns the JSON path on success (including the contract-fail case,
    which is logged as a warning but not treated as a build error).
    Returns None when the sim output tree contains no daily anomaly_log
    files, typical of the minimal test fixtures, which inject no
    anomalies and therefore have nothing to measure recall against.
    Exits non-zero only when evaluate_detection itself fails to produce
    the JSON artifact.
    """
    daily_logs = sorted(sim_output_root.glob("daily/*/*/*/anomaly_log.csv"))
    if not daily_logs:
        log.info(
            "No daily anomaly_log.csv files under %s/daily/ - "
            "skipping detection-quality measurement.",
            sim_output_root,
        )
        return None

    log.info(
        "Aggregating %d daily anomaly_log.csv files for evaluate_detection",
        len(daily_logs),
    )

    detection_quality_path = output_dir / DETECTION_QUALITY_FILE
    repo_root = Path(__file__).resolve().parent.parent
    evaluate_script = repo_root / "scripts" / "evaluate_detection.py"

    with tempfile.TemporaryDirectory() as tmpdir:
        aggregated_log = Path(tmpdir) / "anomaly_log.csv"
        _concatenate_csvs(daily_logs, aggregated_log)
        command = [
            sys.executable, str(evaluate_script),
            "--flags-path", str(flags_path),
            "--metrics-path", str(metrics_path),
            "--anomaly-log-path", str(aggregated_log),
            "--output-path", str(detection_quality_path),
        ]
        if training_seed is not None:
            command += ["--training-seed", str(training_seed)]
        if holdout is not None:
            holdout_logs = sorted(holdout.sim_output_root.glob("daily/*/*/*/anomaly_log.csv"))
            if not holdout_logs:
                log.error("The holdout tree %s has no daily anomaly_log.csv files",
                          holdout.sim_output_root)
                sys.exit(2)
            holdout_log = Path(tmpdir) / "holdout_anomaly_log.csv"
            _concatenate_csvs(holdout_logs, holdout_log)
            command += [
                "--holdout-flags-path", str(holdout.flags_path),
                "--holdout-metrics-path", str(holdout.metrics_path),
                "--holdout-anomaly-log-path", str(holdout_log),
                "--holdout-seed", str(holdout.seed),
            ]
        if time_holdout is not None:
            tree = time_holdout.tree
            time_logs = sorted(tree.sim_output_root.glob("daily/*/*/*/anomaly_log.csv"))
            if not time_logs:
                log.error("The time-based holdout tree %s has no daily anomaly_log.csv "
                          "files", tree.sim_output_root)
                sys.exit(2)
            time_log = Path(tmpdir) / "time_holdout_anomaly_log.csv"
            _concatenate_csvs(time_logs, time_log)
            command += [
                "--time-holdout-flags-path", str(time_holdout.flags_path),
                "--time-holdout-metrics-path", str(time_holdout.metrics_path),
                "--time-holdout-anomaly-log-path", str(time_log),
                "--time-holdout-start", tree.start.isoformat(),
                "--time-holdout-end", tree.end.isoformat(),
                "--fitted-through", tree.fitted_through.isoformat(),
            ]

        eval_result = subprocess.run(command, capture_output=True, text=True)

    if eval_result.returncode not in (0, 1) or not detection_quality_path.is_file():
        log.error(
            "evaluate_detection failed (exit %d) and did not write %s",
            eval_result.returncode,
            detection_quality_path,
        )
        log.error("evaluate_detection stderr:\n%s", eval_result.stderr)
        sys.exit(eval_result.returncode or 3)

    log.info("evaluate_detection output:\n%s", eval_result.stdout.strip())

    # Exit 1 is a floor broken on the training data or the seed holdout,
    # with the JSON still written. The build stops before anything is
    # published. A floor broken only on the time-based holdout exits 0 and
    # is reported inside the JSON.
    if eval_result.returncode == 1:
        log.error(
            "A per-rule detection floor broke on the training data or the seed "
            "holdout (the report above names it); existing files left unchanged."
        )
        sys.exit(EXIT_FLOOR_BROKEN)
    if time_holdout is not None:
        report = json.loads(detection_quality_path.read_text(encoding="utf-8"))
        if not report["floor_checks"]["time_holdout"]["passes"]:
            log.warning(
                "A per-rule floor broke on the time-based holdout; it is shown in "
                "detection_quality.json and does not fail the build."
            )

    return detection_quality_path


def _concatenate_csvs(sources: list[Path], destination: Path) -> None:
    """Concatenate sources into destination with a single header row.

    Avoids a pandas dependency in this helper so the orchestration
    stays import-light; the per-day anomaly_log files share an
    identical five-column header by sim engine convention.
    """
    with destination.open("w", encoding="utf-8", newline="") as out:
        header_written = False
        for src in sources:
            with src.open("r", encoding="utf-8", newline="") as fh:
                header = fh.readline()
                if not header_written:
                    out.write(header)
                    header_written = True
                for line in fh:
                    if line.strip():
                        out.write(line)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _check_holdout_args(parser, args)
    _check_time_holdout_args(parser, args)
    run(
        sim_output_root=args.sim_output_root.resolve(),
        output_dir=args.output_dir.resolve(),
        rules_path=args.rules_path.resolve() if args.rules_path else None,
        training_seed=args.training_seed,
        holdout_root=(args.holdout_sim_output_root.resolve()
                      if args.holdout_sim_output_root else None),
        holdout_seed=args.holdout_seed,
        time_holdout=(
            TimeHoldoutTree(
                args.time_holdout_sim_output_root.resolve(),
                args.time_holdout_start, args.time_holdout_end, args.fitted_through,
            )
            if args.time_holdout_sim_output_root else None
        ),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
