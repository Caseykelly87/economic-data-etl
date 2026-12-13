"""Command-line entry point for exception detection.

Reads ``store_daily_metrics.parquet`` and ``department_daily_metrics.parquet``
(written by ``sim_cli``) plus the store reference data, evaluates the
nine rules in ``config/detection_rules.yaml``, and writes
``anomaly_flags.parquet`` with one row per fired rule. Repeat
invocations against identical input produce a byte-identical file.

Without ``--rules-path`` the rules are the chain's own: the sim tree's
``manifest.json`` names the chain, and a chain with a fit of its own
(``config/chains/<chain>/detection_rules.yaml``) is judged by it. When
no chain is known (``--dim-stores-path``, a tree without a manifest) or
the chain has no fit, the reference chain's ``config/detection_rules.yaml``
is used and a ``detection_rules_defaulted`` warning says so.

The ``dim_stores`` reference data is read either from a sim engine
output tree (``--sim-output-root``) or from a committed
``dim_stores.parquet`` (``--dim-stores-path``); exactly one is required.
The parquet form lets detection re-run against the committed canonical
artifacts without the upstream sim engine output on hand.

Three of the nine rules (``department_coverage``, ``gross_margin_band``,
``department_reconciliation``) need the department-grain frame. Either
``--department-metrics-path`` or ``--skip-department-rules`` is
required; the second runs only the six store-day rules and logs a
warning naming the skipped rules, so a partial run is never silent.
With department metrics, ``--promotions-path`` (the sim's
``promotions/promotions.csv``) is required too: ``gross_margin_band``
judges a department row under an active promotion against its own band.

Exit codes
----------
0
    Success.
1
    A :class:`DetectionError` was raised (config malformed, input
    parquet missing or schema-broken, a store with a trade_area_profile
    the config has no band for). Unexpected exceptions
    propagate with Python's default nonzero exit, mirroring sim_cli.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import pandas as pd
import structlog

from src.atomic_io import write_parquet_atomic
from src.detect_rules import (
    DEPARTMENT_RULE_IDS,
    REFERENCE_CHAIN_ID,
    load_rules_config,
    rules_path_for_chain,
    run_all_rules,
)
from src.exceptions import (
    DetectionError,
    DetectionInputError,
    SchemaValidationError,
)
from src.observability import configure_logging
from src.schemas import DEPARTMENT_DAILY_METRICS_COLUMNS, STORE_DAILY_METRICS_COLUMNS
from src.sim_ingest import load_chain_identity, load_dim_stores, load_promotions

# Columns run_all_rules dereferences off dim_stores. Narrower than the
# full dim_stores schema on purpose: detection does not need the rest.
DIM_STORES_DETECTION_COLUMNS: tuple[str, ...] = (
    "store_id",
    "base_daily_revenue",
    "trade_area_profile",
)

OUTPUT_FILENAME = "anomaly_flags.parquet"

log = structlog.get_logger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="detect_cli",
        description=(
            "Evaluate exception detection rules against the metrics parquet "
            "and write anomaly_flags.parquet."
        ),
    )
    parser.add_argument(
        "--metrics-path",
        type=Path,
        required=True,
        help="Path to store_daily_metrics.parquet produced by sim_cli.",
    )
    department_source = parser.add_mutually_exclusive_group(required=True)
    department_source.add_argument(
        "--department-metrics-path",
        type=Path,
        help=(
            "Path to department_daily_metrics.parquet. Needed by "
            "department_coverage, gross_margin_band and "
            "department_reconciliation."
        ),
    )
    department_source.add_argument(
        "--skip-department-rules",
        action="store_true",
        help=(
            "Run only the six store-day rules. The three department rules "
            "are skipped and a warning is logged."
        ),
    )
    parser.add_argument(
        "--promotions-path",
        type=Path,
        help=(
            "Path to the sim's promotions/promotions.csv. Required with "
            "--department-metrics-path: gross_margin_band uses it to tell "
            "promoted department rows from regular ones."
        ),
    )
    dim_stores_source = parser.add_mutually_exclusive_group(required=True)
    dim_stores_source.add_argument(
        "--sim-output-root",
        type=Path,
        help=(
            "Path to the sim engine's output/ directory; dim_stores is read "
            "from its dimensions/dim_stores.csv."
        ),
    )
    dim_stores_source.add_argument(
        "--dim-stores-path",
        type=Path,
        help=(
            "Path to a committed dim_stores.parquet, as an alternative to "
            "--sim-output-root."
        ),
    )
    parser.add_argument(
        "--rules-path",
        type=Path,
        default=None,
        help=(
            "Path to the detection rules YAML. Default: the rules of the chain "
            "the sim tree's manifest names, else config/detection_rules.yaml."
        ),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Directory to write anomaly_flags.parquet into.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable DEBUG-level logging.",
    )
    return parser


def default_rules_path(sim_output_root: Path | None) -> tuple[Path, str | None]:
    """The rules for a run that names none: those of the chain the sim
    tree was generated for (:func:`src.detect_rules.rules_path_for_chain`).

    Returns the path and, when it is the reference chain's file for a
    run that is not of the reference chain, why: the chain is unknown or
    has no fit of its own. The CLI logs that as ``detection_rules_defaulted``.
    """
    chain_id = None
    if sim_output_root is not None:
        try:
            chain_id = load_chain_identity(sim_output_root).chain_id
        except SchemaValidationError as exc:
            raise DetectionInputError(
                "the sim output's manifest.json cannot be read",
                path=str(sim_output_root), cause=str(exc),
            ) from exc
    path = rules_path_for_chain(chain_id)
    if path != rules_path_for_chain(None) or chain_id == REFERENCE_CHAIN_ID:
        return path, None
    if sim_output_root is None:
        return path, "no sim output tree, so no chain is known"
    if chain_id is None:
        return path, "the sim output names no chain"
    return path, f"chain {chain_id} has no rules file of its own"


def _read_checked_parquet(
    path: Path, required_columns: tuple[str, ...], label: str,
) -> pd.DataFrame:
    """Read a parquet file for detection input.

    Raises :class:`DetectionInputError` when the file is missing,
    unreadable, or lacks a column detection needs. ``label`` names the
    input in error messages (``"metrics"``, ``"dim_stores"``,
    ``"department metrics"``).
    """
    if not path.is_file():
        raise DetectionInputError(f"{label} parquet not found", path=str(path))
    try:
        df = pd.read_parquet(path)
    except (OSError, ValueError) as exc:
        raise DetectionInputError(
            f"{label} parquet unreadable", path=str(path), cause=str(exc),
        ) from exc
    missing = [c for c in required_columns if c not in df.columns]
    if missing:
        raise DetectionInputError(
            f"{label} parquet is missing required columns",
            path=str(path),
            missing_columns=missing,
        )
    return df


def run(
    metrics_path: Path,
    rules_path: Path,
    output_dir: Path,
    *,
    sim_output_root: Path | None = None,
    dim_stores_path: Path | None = None,
    department_metrics_path: Path | None = None,
    skip_department_rules: bool = False,
    promotions_path: Path | None = None,
) -> Path:
    if department_metrics_path is None and not skip_department_rules:
        raise DetectionInputError(
            "department metrics are required unless department rules are "
            "skipped explicitly",
            skipped_rules=list(DEPARTMENT_RULE_IDS),
        )
    if department_metrics_path is not None and skip_department_rules:
        raise DetectionInputError(
            "department metrics were given and department rules were skipped",
            department_metrics_path=str(department_metrics_path),
        )

    if dim_stores_path is None and sim_output_root is None:
        raise DetectionInputError(
            "dim_stores needs either dim_stores_path or sim_output_root",
        )

    log.info("loading_rules_config", rules_path=str(rules_path))
    rules_config = load_rules_config(rules_path)

    if dim_stores_path is not None:
        log.info("loading_dim_stores", dim_stores_path=str(dim_stores_path))
        dim_stores = _read_checked_parquet(
            dim_stores_path, DIM_STORES_DETECTION_COLUMNS, "dim_stores",
        )
    elif sim_output_root is not None:
        log.info("loading_dim_stores", sim_output_root=str(sim_output_root))
        try:
            dim_stores = load_dim_stores(sim_output_root)
        except SchemaValidationError as exc:
            raise DetectionInputError(
                "dim_stores load failed",
                path=str(sim_output_root), cause=str(exc),
            ) from exc

    log.info("reading_metrics_parquet", metrics_path=str(metrics_path))
    metrics_df = _read_checked_parquet(
        metrics_path, STORE_DAILY_METRICS_COLUMNS, "metrics",
    )
    log.info("metrics_loaded", row_count=len(metrics_df))

    department_metrics_df = None
    promotions_df = None
    if department_metrics_path is None:
        log.warning(
            "department_rules_skipped",
            skipped_rules=list(DEPARTMENT_RULE_IDS),
            reason="--skip-department-rules",
        )
    else:
        if promotions_path is None:
            raise DetectionInputError(
                "department rules need the promotions table (promotions_path)",
                rule_id="gross_margin_band",
            )
        log.info(
            "reading_department_metrics_parquet",
            department_metrics_path=str(department_metrics_path),
        )
        department_metrics_df = _read_checked_parquet(
            department_metrics_path,
            DEPARTMENT_DAILY_METRICS_COLUMNS,
            "department metrics",
        )
        log.info(
            "department_metrics_loaded", row_count=len(department_metrics_df),
        )
        try:
            promotions_df = load_promotions(promotions_path)
        except SchemaValidationError as exc:
            raise DetectionInputError(
                "promotions load failed", path=str(promotions_path), cause=str(exc),
            ) from exc
        log.info("promotions_loaded", row_count=len(promotions_df))

    flags = run_all_rules(
        metrics_df, dim_stores, rules_config,
        department_metrics_df=department_metrics_df,
        promotions_df=promotions_df,
    )

    log.info("detection_complete", flag_count=len(flags))

    output_path = write_parquet_atomic(flags, Path(output_dir) / OUTPUT_FILENAME)
    log.info(
        "anomaly_flags_written",
        output_path=str(output_path),
        flag_count=len(flags),
    )
    return output_path


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.department_metrics_path is not None and args.promotions_path is None:
        parser.error("--promotions-path is required with --department-metrics-path")
    if args.verbose:
        os.environ["LOG_LEVEL"] = "debug"
    configure_logging()

    try:
        rules_path = args.rules_path
        if rules_path is None:
            rules_path, fallback = default_rules_path(args.sim_output_root)
            if fallback is not None:
                log.warning(
                    "detection_rules_defaulted", rules_path=str(rules_path), reason=fallback,
                )
        run(
            args.metrics_path,
            rules_path,
            args.output_dir,
            sim_output_root=args.sim_output_root,
            dim_stores_path=args.dim_stores_path,
            department_metrics_path=args.department_metrics_path,
            skip_department_rules=args.skip_department_rules,
            promotions_path=args.promotions_path,
        )
    except DetectionError as exc:
        log.error(
            "detection_failed",
            error=str(exc),
            error_type=type(exc).__name__,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
