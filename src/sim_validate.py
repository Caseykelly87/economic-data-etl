"""Data quality checks on parsed sim engine records.

These checks run after the source adapter has parsed every CSV and
before any output is built or written. Each one states a rule the
input must meet; a violation raises :class:`DataQualityError` (or
:class:`ReconciliationError` for the row-count rule) carrying the rule
name and the offending file, and the run stops with exit code 1.

Rules
-----
``row_count_matches_source``
    Every ``store_summary.csv`` / ``department_sales.csv`` under
    ``daily/`` is found by an independent recursive search, its data
    lines are counted from the raw text, and that count must equal the
    number of records loaded from that file. Catches files the walker
    skipped (for example a misnamed date folder) and rows the parser
    dropped.
Duplicate department rows and missing departments are not rejected
here. The sim injects both on purpose, and detection reports them as
``department_coverage`` flags.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Iterable, Sequence

from src.exceptions import ReconciliationError
from src.schemas import DepartmentSalesRecord, StoreSummaryRecord

STORE_SUMMARY_FILENAME = "store_summary.csv"
DEPARTMENT_SALES_FILENAME = "department_sales.csv"


def validate_store_summaries(
    records: Sequence[StoreSummaryRecord], root: Path,
) -> None:
    """Run every store-grain rule. Raises on the first violation."""
    check_row_counts(records, root, STORE_SUMMARY_FILENAME)


def validate_department_sales(
    records: Sequence[DepartmentSalesRecord], root: Path,
) -> None:
    """Run every department-grain rule. Raises on the first violation."""
    check_row_counts(records, root, DEPARTMENT_SALES_FILENAME)


def count_data_lines(csv_path: Path) -> int:
    """Count non-blank lines after the header, reading the raw text.

    Deliberately independent of the csv module the adapter uses, so the
    two counts can disagree when the parser loses rows. The sim's daily
    files hold no quoted multi-line fields, which this count relies on.
    """
    with Path(csv_path).open("r", encoding="utf-8", newline="") as f:
        lines = [line for line in f if line.strip()]
    return max(len(lines) - 1, 0)


def check_row_counts(
    records: Iterable[StoreSummaryRecord | DepartmentSalesRecord],
    root: Path,
    filename: str,
) -> None:
    """Rule ``row_count_matches_source``."""
    loaded = Counter(str(Path(r.source_path)) for r in records)
    daily_root = Path(root) / "daily"
    for csv_path in sorted(daily_root.rglob(filename)):
        expected = count_data_lines(csv_path)
        actual = loaded.get(str(csv_path), 0)
        if expected != actual:
            raise ReconciliationError(
                "rows loaded do not match data lines in the source file",
                rule="row_count_matches_source",
                path=str(csv_path),
                source_data_lines=expected,
                rows_loaded=actual,
            )
