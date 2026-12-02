"""Command-line entry point for sim engine ingestion.

Reads the sim engine's output tree, runs the data quality rules in
:mod:`src.sim_validate`, builds the output frames, and only then writes
``store_daily_metrics.parquet``, ``dim_stores.parquet`` and (unless
``--no-departments``) ``department_daily_metrics.parquet``. Every check
runs before the first write, so a failing input leaves any existing
outputs untouched. Each file is written to a temporary name and moved
into place, so a reader never sees a partial file. Repeat invocations
against identical input produce byte-identical output.

Exit codes
----------
0
    Success.
1
    A :class:`SimIngestError` was raised (schema, reconciliation or data
    quality failure). The log line names the rule and the file.
    Unexpected exceptions propagate with Python's default nonzero exit.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from pathlib import Path
from typing import Sequence

import pandas as pd
import structlog

from src.atomic_io import write_parquet_atomic
from src.exceptions import SchemaValidationError, SimIngestError
from src.observability import configure_logging
from src.schemas import DIM_STORES_FULL_COLUMNS
from src.sim_ingest import (
    load_department_sales,
    load_dim_stores,
    load_store_summaries,
)
from src.sim_transform import (
    build_department_daily_metrics,
    build_store_daily_metrics,
)
from src.sim_validate import (
    find_duplicate_department_keys,
    validate_department_sales,
    validate_store_summaries,
)

OUTPUT_FILENAME = "store_daily_metrics.parquet"
DEPARTMENT_OUTPUT_FILENAME = "department_daily_metrics.parquet"
DIM_STORES_OUTPUT_FILENAME = "dim_stores.parquet"

log = structlog.get_logger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sim_cli",
        description=(
            "Validate the sim engine's daily output tree and write the "
            "store, department and dim_stores parquet files."
        ),
    )
    parser.add_argument(
        "--input-root",
        type=Path,
        required=True,
        help="Path to the sim engine's output/ directory.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Directory to write the output parquet files into.",
    )
    parser.add_argument(
        "--no-departments",
        action="store_true",
        help=(
            "Skip department_sales.csv. Only store_daily_metrics.parquet "
            "and dim_stores.parquet are written."
        ),
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable DEBUG-level logging.",
    )
    return parser


def build_dim_stores_frame(dim_stores: pd.DataFrame) -> pd.DataFrame:
    """Return dim_stores in canonical column order, sorted by ``store_id``.

    Sorting and a fixed column order make repeat runs byte-identical
    regardless of the source CSV's ordering.

    Raises
    ------
    SchemaValidationError
        When the source is missing any column of
        :data:`DIM_STORES_FULL_COLUMNS`.
    """
    missing = [c for c in DIM_STORES_FULL_COLUMNS if c not in dim_stores.columns]
    if missing:
        raise SchemaValidationError(
            "dim_stores.csv is missing columns required for dim_stores.parquet",
            missing_columns=missing,
        )
    df = dim_stores[list(DIM_STORES_FULL_COLUMNS)].copy()
    return df.sort_values(by="store_id", kind="mergesort").reset_index(drop=True)


def build_outputs(
    input_root: Path,
    *,
    include_departments: bool = True,
    dates: Sequence[date] | None = None,
) -> dict[str, pd.DataFrame]:
    """Load, validate and transform the sim tree. Writes nothing.

    With ``dates``, only those date folders are read and validated, and
    every one of them must exist; the database load uses this to take one
    business date, or a range, out of a tree that holds others.

    Returns a mapping of output file name to frame.
    """
    log.info("loading_dim_stores", input_root=str(input_root))
    dim_stores = load_dim_stores(input_root)
    outputs = {DIM_STORES_OUTPUT_FILENAME: build_dim_stores_frame(dim_stores)}

    log.info("walking_store_summary_tree", input_root=str(input_root))
    summaries = list(load_store_summaries(input_root, dates=dates))
    log.info("ingestion_records_collected", record_count=len(summaries))
    validate_store_summaries(summaries, input_root, dim_stores["store_id"], dates)
    log.info("validation_passed", grain="store_day", record_count=len(summaries))
    outputs[OUTPUT_FILENAME] = build_store_daily_metrics(summaries, dim_stores)

    if include_departments:
        log.info("walking_department_sales_tree", input_root=str(input_root))
        dept_records = list(load_department_sales(input_root, dates=dates))
        log.info(
            "ingestion_records_collected",
            record_count=len(dept_records),
            grain="store_day_department",
        )
        validate_department_sales(dept_records, input_root, summaries, dates)
        duplicates = find_duplicate_department_keys(dept_records)
        if duplicates:
            log.warning(
                "duplicate_department_rows",
                count=len(duplicates),
                note="kept for detection (department_coverage)",
                files=sorted({d["path"] for d in duplicates}),
            )
        log.info(
            "validation_passed",
            grain="store_day_department",
            record_count=len(dept_records),
        )
        outputs[DEPARTMENT_OUTPUT_FILENAME] = build_department_daily_metrics(
            dept_records, dim_stores,
        )
    return outputs


def run(
    input_root: Path, output_dir: Path, *, include_departments: bool = True,
) -> list[Path]:
    """Build every output, then write each one atomically. Returns the paths."""
    outputs = build_outputs(input_root, include_departments=include_departments)
    written: list[Path] = []
    for filename, df in outputs.items():
        path = write_parquet_atomic(df, Path(output_dir) / filename)
        log.info("parquet_written", row_count=len(df), output_path=str(path))
        written.append(path)
    return written


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.verbose:
        os.environ["LOG_LEVEL"] = "debug"
    configure_logging()

    try:
        run(
            args.input_root,
            args.output_dir,
            include_departments=not args.no_departments,
        )
    except SimIngestError as exc:
        log.error(
            "sim_ingestion_failed",
            error=str(exc),
            error_type=type(exc).__name__,
            rule=exc.context.get("rule"),
            path=exc.context.get("path"),
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
