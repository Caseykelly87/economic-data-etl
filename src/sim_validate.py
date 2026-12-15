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
``date_matches_folder``
    Each row's ``date_key`` must equal the date encoded in its
    ``daily/YYYY/MM/DD/`` folder, and the folder must be a real date.
``unique_store_day``
    A ``(date, store_id)`` pair appears at most once in the store
    summaries.
``store_days_follow_open_dates``
    A store is open on ``open_date <= date < close_date`` (no close date:
    still open). Across the input's dates (the earliest to the latest date
    in the tree, or the requested range), every store in ``dim_stores``
    has a store summary row on each date it is open, and none on a date
    it is not open: before it opened or from its close date on.
``department_store_days_match_summary``
    The ``(date, store_id)`` store-days in the department files equal
    those in the store summaries. A store-day with no department rows at
    all, or department rows for a store-day with no store summary row,
    is a broken input. One department missing from a store-day that has
    others is the sim's ``missing_department`` anomaly and is left for
    detection.
``non_negative_sales_and_counts``
    Store ``net_sales_total`` and ``transactions_total``, and department
    ``transactions`` and ``units_sold``, are present and not negative.
    Department ``net_sales`` is deliberately not checked: the sim's
    integrity-breach injection can push a small department below zero,
    and detection has to see that row rather than have ingest reject it.

Duplicate department rows and missing departments are not rejected
here. The sim injects both on purpose (its ``duplicate_row`` and
``missing_department`` anomaly types), and detection reports them as
``department_coverage`` flags. Duplicate ``(date, store_id,
department_id)`` keys are still found by
:func:`find_duplicate_department_keys` and logged as a warning by
``sim_cli``, so they are visible at ingest and nobody downstream
assumes the key is unique.
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable, Sequence

import pandas as pd

from src.exceptions import DataQualityError, ReconciliationError
from src.schemas import DepartmentSalesRecord, StoreSummaryRecord

STORE_SUMMARY_FILENAME = "store_summary.csv"
DEPARTMENT_SALES_FILENAME = "department_sales.csv"


def validate_store_summaries(
    records: Sequence[StoreSummaryRecord],
    root: Path,
    dim_stores: pd.DataFrame,
    dates: Sequence[date] | None = None,
) -> None:
    """Run every store-grain rule. Raises on the first violation.

    With ``dates`` (a ranged load), the row-count and open-date rules
    cover those dates only, and the open-date rule spans the whole
    requested range.
    """
    check_row_counts(records, root, STORE_SUMMARY_FILENAME, dates)
    check_dates_match_folders(records)
    check_unique_store_days(records)
    expected = (min(dates), max(dates)) if dates else None
    check_store_days_follow_open_dates(records, root, dim_stores, expected_range=expected)
    check_non_negative(records, ("net_sales_total", "transactions_total"))


def validate_department_sales(
    records: Sequence[DepartmentSalesRecord],
    root: Path,
    store_records: Sequence[StoreSummaryRecord],
    dates: Sequence[date] | None = None,
) -> None:
    """Run every department-grain rule. Raises on the first violation."""
    check_row_counts(records, root, DEPARTMENT_SALES_FILENAME, dates)
    check_dates_match_folders(records)
    check_department_store_days(records, store_records, root)
    check_non_negative(records, ("transactions", "units_sold"))


def count_data_lines(csv_path: Path) -> int:
    """Count non-blank lines after the header, reading the raw text.

    Deliberately independent of the csv module the adapter uses, so the
    two counts can disagree when the parser loses rows. The sim's daily
    files hold no quoted multi-line fields, which this count relies on.
    """
    with Path(csv_path).open("r", encoding="utf-8", newline="") as f:
        lines = [line for line in f if line.strip()]
    return max(len(lines) - 1, 0)


def find_duplicate_department_keys(
    records: Iterable[DepartmentSalesRecord],
) -> list[dict]:
    """Return one entry per repeated ``(date, store_id, department_id)``.

    Not a failing rule: see the module docstring. Each entry names the
    file and the key.
    """
    seen: set[tuple[date, int, int]] = set()
    duplicates: list[dict] = []
    for r in records:
        key = (r.date, r.store_id, r.department_id)
        if key in seen:
            duplicates.append({
                "path": r.source_path,
                "date": r.date.isoformat(),
                "store_id": r.store_id,
                "department_id": r.department_id,
            })
        seen.add(key)
    return duplicates


def check_row_counts(
    records: Iterable[StoreSummaryRecord | DepartmentSalesRecord],
    root: Path,
    filename: str,
    dates: Sequence[date] | None = None,
) -> None:
    """Rule ``row_count_matches_source``.

    Without ``dates`` every file of that name under ``daily/`` is found by
    a recursive search. With ``dates`` the search runs inside each
    requested date's folder, so folders outside the range are not read.
    """
    loaded = Counter(str(Path(r.source_path)) for r in records)
    daily_root = Path(root) / "daily"
    if dates is None:
        candidates = sorted(daily_root.rglob(filename))
    else:
        candidates = [
            path
            for d in sorted(dates)
            for path in sorted(
                (daily_root / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}").rglob(filename)
            )
        ]
    for csv_path in candidates:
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


def folder_date(source_path: str) -> date | None:
    """Return the date encoded in ``.../daily/YYYY/MM/DD/<file>``, or None."""
    parts = Path(source_path).parts
    if len(parts) < 4:
        return None
    yyyy, mm, dd = parts[-4], parts[-3], parts[-2]
    try:
        return date(int(yyyy), int(mm), int(dd))
    except ValueError:
        return None


def check_dates_match_folders(
    records: Iterable[StoreSummaryRecord | DepartmentSalesRecord],
) -> None:
    """Rule ``date_matches_folder``."""
    for r in records:
        expected = folder_date(r.source_path)
        if expected is None:
            raise DataQualityError(
                "folder name is not a valid YYYY/MM/DD date",
                rule="date_matches_folder",
                path=r.source_path,
            )
        if r.date != expected:
            raise DataQualityError(
                "row date does not match the date of its folder",
                rule="date_matches_folder",
                path=r.source_path,
                row_date=r.date.isoformat(),
                folder_date=expected.isoformat(),
                store_id=r.store_id,
            )


def check_unique_store_days(records: Iterable[StoreSummaryRecord]) -> None:
    """Rule ``unique_store_day``."""
    seen: dict[tuple[date, int], str] = {}
    for r in records:
        key = (r.date, r.store_id)
        if key in seen:
            raise DataQualityError(
                "store-day appears more than once in the store summaries",
                rule="unique_store_day",
                path=r.source_path,
                first_seen_in=seen[key],
                date=r.date.isoformat(),
                store_id=r.store_id,
            )
        seen[key] = r.source_path


def store_open_dates(dim_stores: pd.DataFrame) -> dict[int, tuple[date, date | None]]:
    """Each store's open date and close date (None while it trades), from
    the ``open_date`` and optional ``close_date`` columns of dim_stores."""
    closes = (
        dim_stores["close_date"] if "close_date" in dim_stores.columns
        else [None] * len(dim_stores)
    )
    spans: dict[int, tuple[date, date | None]] = {}
    for store_id, opened, closed in zip(dim_stores["store_id"], dim_stores["open_date"], closes):
        close = None if closed is None or pd.isna(closed) else _as_date(closed)
        spans[int(store_id)] = (_as_date(opened), close)
    return spans


def _as_date(value: object) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def _summary_path(root: Path, d: date) -> Path:
    return Path(root) / "daily" / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}" / STORE_SUMMARY_FILENAME


def check_store_days_follow_open_dates(
    records: Iterable[StoreSummaryRecord],
    root: Path,
    dim_stores: pd.DataFrame,
    expected_range: tuple[date, date] | None = None,
) -> None:
    """Rule ``store_days_follow_open_dates``.

    Over the earliest to the latest date in the tree, or over
    ``expected_range`` when a ranged load passes one, each store in
    ``dim_stores`` has a store summary row on exactly the dates it is
    open (``open_date <= date < close_date``). A missing row on an open
    date is missing data; a row before the store opened or from its close
    date on is a store-day that cannot exist. Stores are checked in id
    order and the first wrong date of the first wrong store is reported.
    """
    records = list(records)
    dates_by_store: dict[int, set[date]] = defaultdict(set)
    for r in records:
        dates_by_store[r.store_id].add(r.date)
    if expected_range is not None:
        first, last = expected_range
    elif not records:
        return
    else:
        first = min(r.date for r in records)
        last = max(r.date for r in records)

    for store_id, (opened, closed) in sorted(store_open_dates(dim_stores).items()):
        start = max(first, opened)
        end = last if closed is None else min(last, closed - timedelta(days=1))
        have = dates_by_store.get(store_id, set())
        outside = sorted(d for d in have if d < opened or (closed is not None and d >= closed))
        if outside:
            d = outside[0]
            raise DataQualityError(
                "store has a store summary row on a date it is not open "
                f"({'before it opened' if d < opened else 'on or after its close date'})",
                rule="store_days_follow_open_dates",
                path=str(_summary_path(root, d)),
                store_id=store_id,
                date=d.isoformat(),
                open_date=opened.isoformat(),
                close_date=closed.isoformat() if closed else None,
                rows_outside=len(outside),
            )
        open_days = (end - start).days + 1
        if open_days <= 0:
            continue
        missing = [
            start + timedelta(days=i) for i in range(open_days)
            if start + timedelta(days=i) not in have
        ]
        if missing:
            d = missing[0]
            raise DataQualityError(
                "store is open but has no store summary row for a date in the input's range",
                rule="store_days_follow_open_dates",
                path=str(_summary_path(root, d)),
                store_id=store_id,
                missing_date=d.isoformat(),
                missing_days=len(missing),
                open_range=f"{start.isoformat()} to {end.isoformat()}",
            )


def check_department_store_days(
    department_records: Iterable[DepartmentSalesRecord],
    store_records: Iterable[StoreSummaryRecord],
    root: Path,
) -> None:
    """Rule ``department_store_days_match_summary``."""
    store_days = {(r.date, r.store_id) for r in store_records}
    dept_paths: dict[tuple[date, int], str] = {}
    for r in department_records:
        dept_paths.setdefault((r.date, r.store_id), r.source_path)

    extra = sorted(set(dept_paths) - store_days)
    if extra:
        d, store_id = extra[0]
        raise DataQualityError(
            "department rows for a store-day with no store summary row",
            rule="department_store_days_match_summary",
            path=dept_paths[extra[0]],
            date=d.isoformat(),
            store_id=store_id,
            store_days_affected=len(extra),
        )
    missing = sorted(store_days - set(dept_paths))
    if missing:
        d, store_id = missing[0]
        expected = (
            Path(root) / "daily" / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}"
            / DEPARTMENT_SALES_FILENAME
        )
        raise DataQualityError(
            "store-day has no department rows",
            rule="department_store_days_match_summary",
            path=str(expected),
            date=d.isoformat(),
            store_id=store_id,
            store_days_affected=len(missing),
        )


def check_non_negative(
    records: Iterable[StoreSummaryRecord | DepartmentSalesRecord],
    fields: Sequence[str],
) -> None:
    """Rule ``non_negative_sales_and_counts``.

    A NaN parsed from a ``nan`` cell and an infinity parsed from an
    ``inf`` cell fail the rule too.
    """
    for r in records:
        for field in fields:
            value = getattr(r, field)
            if not (math.isfinite(value) and value >= 0):
                raise DataQualityError(
                    "value is negative, missing or not finite",
                    rule="non_negative_sales_and_counts",
                    path=r.source_path,
                    column=field,
                    value=value,
                    date=r.date.isoformat(),
                    store_id=r.store_id,
                )
