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

Usage
-----
    python scripts/build_canonical_fixtures.py \\
        --sim-output-root /path/to/sim/engine/output \\
        --output-dir data/processed/canonical/

Exit codes
----------
0
    All files written. detection_quality.json is written when the sim
    tree holds daily anomaly_log.csv files; otherwise any existing
    detection_quality.json is removed, because it would describe other
    data. A broken regression floor is logged as a warning and does not
    fail the build.
nonzero
    The wrapped sim_cli or detect_cli failed, or evaluate_detection
    failed in a way that prevented the JSON artifact from being
    written; their stderr is surfaced to this script's stderr.
"""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

PARQUET_FILES = (
    "store_daily_metrics.parquet",
    "department_daily_metrics.parquet",
    "dim_stores.parquet",
    "anomaly_flags.parquet",
)
DETECTION_QUALITY_FILE = "detection_quality.json"
STAGING_PREFIX = ".staging-"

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
        default=Path("config/detection_rules.yaml"),
        help="Path to the detection rules config (default: config/detection_rules.yaml).",
    )
    return parser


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


def run(sim_output_root: Path, output_dir: Path, rules_path: Path) -> None:
    """Build every file in a staging folder, then move them into place."""
    _validate_input_root(sim_output_root)
    output_dir.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=STAGING_PREFIX, dir=output_dir))
    try:
        detection_quality = _build(sim_output_root, staging, rules_path)
        _publish(staging, output_dir, detection_quality)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def _build(sim_output_root: Path, staging: Path, rules_path: Path) -> bool:
    """Run the three steps into ``staging``. Returns whether
    detection_quality.json was produced. Exits non-zero on failure."""
    log.info("Step 1/3: sim_cli (store, department and dim_stores parquets)")
    _run_step("sim_cli", [
        sys.executable, "-m", "src.sim_cli",
        "--input-root", str(sim_output_root),
        "--output-dir", str(staging),
    ])
    metrics_path = staging / "store_daily_metrics.parquet"
    department_metrics_path = staging / "department_daily_metrics.parquet"
    for path in (metrics_path, department_metrics_path, staging / "dim_stores.parquet"):
        _require_file(path, "sim_cli")

    log.info("Step 2/3: detect_cli (anomaly_flags.parquet)")
    _run_step("detect_cli", [
        sys.executable, "-m", "src.detect_cli",
        "--metrics-path", str(metrics_path),
        "--department-metrics-path", str(department_metrics_path),
        "--promotions-path", str(sim_output_root / "promotions" / "promotions.csv"),
        "--sim-output-root", str(sim_output_root),
        "--rules-path", str(rules_path),
        "--output-dir", str(staging),
    ])
    flags_path = staging / "anomaly_flags.parquet"
    _require_file(flags_path, "detect_cli")

    log.info("Step 3/3: evaluate_detection (detection_quality.json)")
    produced = _run_evaluate_detection(
        sim_output_root=sim_output_root,
        metrics_path=metrics_path,
        flags_path=flags_path,
        output_dir=staging,
    )
    return produced is not None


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

        eval_result = subprocess.run(
            [
                sys.executable, str(evaluate_script),
                "--flags-path", str(flags_path),
                "--metrics-path", str(metrics_path),
                "--anomaly-log-path", str(aggregated_log),
                "--output-path", str(detection_quality_path),
            ],
            capture_output=True,
            text=True,
        )

    if not detection_quality_path.is_file():
        log.error(
            "evaluate_detection failed (exit %d) and did not write %s",
            eval_result.returncode,
            detection_quality_path,
        )
        log.error("evaluate_detection stderr:\n%s", eval_result.stderr)
        sys.exit(eval_result.returncode or 3)

    log.info("evaluate_detection output:\n%s", eval_result.stdout.strip())

    # A broken regression floor is exit code 1 with the JSON still
    # written. It is reported, not treated as a build failure.
    if eval_result.returncode != 0:
        log.warning(
            "Detection regression floor broken (evaluate_detection exit %d); "
            "detection_quality.json was written with the figures.",
            eval_result.returncode,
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
    args = build_parser().parse_args(argv)
    run(
        sim_output_root=args.sim_output_root.resolve(),
        output_dir=args.output_dir.resolve(),
        rules_path=args.rules_path.resolve(),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
