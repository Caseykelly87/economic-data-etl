"""Source adapter for the grocery simulation engine's output tree.

This module owns every piece of source-format knowledge: where files live,
how the directory tree is laid out, how CSV rows are parsed, and how type
coercion is applied. Its public surface is intentionally narrow, two
functions returning typed records or a DataFrame, so that a future
alternate-transport adapter (e.g. a Google Sheets reader) can be swapped
in without any change to downstream ``sim_transform`` or ``sim_cli``.
"""

from __future__ import annotations

import csv
from datetime import date, timedelta
from pathlib import Path
from typing import Iterator, Sequence

import pandas as pd

from src.exceptions import ReconciliationError, SchemaValidationError
from src.schemas import (
    DEPARTMENT_SALES_REQUIRED_COLUMNS,
    DIM_STORES_REQUIRED_COLUMNS,
    STORE_SUMMARY_REQUIRED_COLUMNS,
    DepartmentSalesRecord,
    StoreSummaryRecord,
)


def date_range(start: date, end: date) -> list[date]:
    """Every date from ``start`` through ``end``, inclusive."""
    if end < start:
        raise ValueError(f"start {start.isoformat()} is after end {end.isoformat()}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def date_dir(root: Path, d: date) -> Path:
    """``{root}/daily/YYYY/MM/DD``, the sim's folder for one date."""
    return Path(root) / "daily" / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}"


def _date_dirs(root: Path, dates: Sequence[date] | None) -> list[Path]:
    """The date folders to read, in date order.

    Without ``dates``, every ``daily/YYYY/MM/DD`` folder in the tree. With
    ``dates``, exactly those folders: other folders in the tree (the sim's
    ``run`` also writes the six days before its anchor and the date a year
    earlier) are not read, and a requested date with no folder raises.
    """
    daily_root = Path(root) / "daily"
    if not daily_root.is_dir():
        raise ReconciliationError(
            "sim engine output has no daily/ subtree",
            path=str(daily_root),
        )
    if dates is not None:
        dirs = []
        for d in sorted(dates):
            folder = date_dir(root, d)
            if not folder.is_dir():
                raise ReconciliationError(
                    "sim output has no folder for a requested date",
                    path=str(folder),
                    missing_date=d.isoformat(),
                )
            dirs.append(folder)
        return dirs

    date_dirs = sorted(p for p in daily_root.glob("????/??/??") if p.is_dir())
    if not date_dirs:
        raise ReconciliationError(
            "no date directories found under daily/",
            path=str(daily_root),
        )
    return date_dirs


def load_store_summaries(
    root: Path, dates: Sequence[date] | None = None,
) -> Iterator[StoreSummaryRecord]:
    """Walk ``{root}/daily/{YYYY}/{MM}/{DD}/`` and yield one record per CSV row.

    With ``dates``, only those date folders are read (see :func:`_date_dirs`).

    The walker sorts matched paths so yield order is deterministic across
    runs and platforms. Every ``store_summary.csv`` is validated against
    :data:`STORE_SUMMARY_REQUIRED_COLUMNS`; extra columns are silently
    ignored so additions to the sim engine's output do not break ingestion.

    Parameters
    ----------
    root:
        Path to the sim engine's ``output/`` directory. The function
        expects ``output/daily/`` beneath it.

    Yields
    ------
    StoreSummaryRecord
        One record per CSV row across every discovered file.

    Raises
    ------
    ReconciliationError
        When ``output/daily/`` does not exist, when no date directories
        are found, when a requested date has no folder, or when a walked
        date directory does not contain ``store_summary.csv``.
    SchemaValidationError
        When a ``store_summary.csv`` is missing a required column.
    """
    for date_dir in _date_dirs(root, dates):
        csv_path = date_dir / "store_summary.csv"
        if not csv_path.is_file():
            raise ReconciliationError(
                "walked date directory is missing store_summary.csv",
                path=str(date_dir),
            )
        yield from _read_store_summary(csv_path)


def load_department_sales(
    root: Path, dates: Sequence[date] | None = None,
) -> Iterator[DepartmentSalesRecord]:
    """Walk ``{root}/daily/{YYYY}/{MM}/{DD}/`` and yield department records.

    With ``dates``, only those date folders are read (see :func:`_date_dirs`).

    Mirrors :func:`load_store_summaries` but reads ``department_sales.csv``
    from each date directory instead of ``store_summary.csv``. Yield order
    is deterministic across runs and platforms (date dirs are sorted, and
    the CSV's row order is preserved within each file). Every CSV is
    validated against :data:`DEPARTMENT_SALES_REQUIRED_COLUMNS`; extra
    columns are silently ignored so additions to the sim engine's output
    do not break ingestion.

    Parameters
    ----------
    root:
        Path to the sim engine's ``output/`` directory. The function
        expects ``output/daily/`` beneath it.

    Yields
    ------
    DepartmentSalesRecord
        One record per CSV row across every discovered file.

    Raises
    ------
    ReconciliationError
        When ``output/daily/`` does not exist, when no date directories
        are found, when a requested date has no folder, or when a walked
        date directory does not contain ``department_sales.csv``.
    SchemaValidationError
        When a ``department_sales.csv`` is missing a required column or
        contains an unparseable row.
    """
    for date_dir in _date_dirs(root, dates):
        csv_path = date_dir / "department_sales.csv"
        if not csv_path.is_file():
            raise ReconciliationError(
                "walked date directory is missing department_sales.csv",
                path=str(date_dir),
            )
        yield from _read_department_sales(csv_path)


def load_dim_stores(root: Path) -> pd.DataFrame:
    """Read ``{root}/dimensions/dim_stores.csv`` into a DataFrame.

    Only ``store_id`` is contractually required (and coerced to ``int``);
    other columns pass through unchanged so they remain available to any
    future caller without schema changes here.

    Raises
    ------
    SchemaValidationError
        When the file is missing, unreadable, or lacks required columns.
    """
    csv_path = Path(root) / "dimensions" / "dim_stores.csv"
    if not csv_path.is_file():
        raise SchemaValidationError(
            "dim_stores.csv not found",
            path=str(csv_path),
        )

    df = pd.read_csv(csv_path)
    missing = DIM_STORES_REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise SchemaValidationError(
            "dim_stores.csv is missing required columns",
            path=str(csv_path),
            missing_columns=sorted(missing),
        )

    df["store_id"] = df["store_id"].astype(int)
    return df


PROMOTIONS_REQUIRED_COLUMNS: tuple[str, ...] = ("department_id", "start_date", "end_date")


def load_promotions(path: Path) -> pd.DataFrame:
    """Read the sim's ``promotions/promotions.csv``.

    Promotions are chain-wide: one row per department and date range,
    end date inclusive. Returns ``department_id`` (int) and
    ``start_date`` / ``end_date`` (``datetime.date``).

    Raises
    ------
    SchemaValidationError
        When the file is missing, lacks a required column, has a date that
        does not parse, or has a promotion that ends before it starts.
    """
    csv_path = Path(path)
    if not csv_path.is_file():
        raise SchemaValidationError("promotions.csv not found", path=str(csv_path))
    df = pd.read_csv(csv_path)
    missing = [c for c in PROMOTIONS_REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise SchemaValidationError(
            "promotions.csv is missing required columns",
            path=str(csv_path), missing_columns=missing,
        )
    try:
        out = pd.DataFrame({
            "department_id": df["department_id"].astype(int),
            "start_date": [date.fromisoformat(str(x)) for x in df["start_date"]],
            "end_date": [date.fromisoformat(str(x)) for x in df["end_date"]],
        })
    except ValueError as exc:
        raise SchemaValidationError(
            "unparseable row in promotions.csv", path=str(csv_path), cause=str(exc),
        ) from exc
    backwards = out[out["end_date"] < out["start_date"]]
    if len(backwards):
        raise SchemaValidationError(
            "promotion ends before it starts",
            path=str(csv_path), rows=backwards.index.tolist()[:5],
        )
    return out


def _read_store_summary(csv_path: Path) -> Iterator[StoreSummaryRecord]:
    """Parse a single store_summary.csv into typed records."""
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = set(reader.fieldnames or [])
        missing = STORE_SUMMARY_REQUIRED_COLUMNS - fieldnames
        if missing:
            raise SchemaValidationError(
                "store_summary.csv is missing required columns",
                path=str(csv_path),
                missing_columns=sorted(missing),
            )

        source_path = str(csv_path)
        header_len = len(reader.fieldnames or [])
        for row in reader:
            _check_field_count(
                row, header_len, source_path, reader.line_num, "store_summary.csv",
            )
            try:
                yield StoreSummaryRecord(
                    date=date.fromisoformat(row["date_key"]),
                    store_id=int(row["store_id"]),
                    net_sales_total=float(row["net_sales_total"]),
                    transactions_total=int(row["transactions_total"]),
                    labor_cost_pct=_parse_optional_float(row["labor_cost_pct"]),
                    source_path=source_path,
                )
            except (ValueError, KeyError, TypeError) as exc:
                raise SchemaValidationError(
                    "unparseable row in store_summary.csv",
                    path=source_path,
                    row=row,
                    cause=str(exc),
                ) from exc


def _read_department_sales(csv_path: Path) -> Iterator[DepartmentSalesRecord]:
    """Parse a single department_sales.csv into typed records."""
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = set(reader.fieldnames or [])
        missing = DEPARTMENT_SALES_REQUIRED_COLUMNS - fieldnames
        if missing:
            raise SchemaValidationError(
                "department_sales.csv is missing required columns",
                path=str(csv_path),
                missing_columns=sorted(missing),
            )

        source_path = str(csv_path)
        header_len = len(reader.fieldnames or [])
        for row in reader:
            _check_field_count(
                row, header_len, source_path, reader.line_num, "department_sales.csv",
            )
            try:
                yield DepartmentSalesRecord(
                    date=date.fromisoformat(row["date_key"]),
                    store_id=int(row["store_id"]),
                    department_id=int(row["department_id"]),
                    net_sales=float(row["net_sales"]),
                    transactions=int(row["transactions"]),
                    units_sold=int(row["units_sold"]),
                    gross_margin_pct=float(row["gross_margin_pct"]),
                    source_path=source_path,
                )
            except (ValueError, KeyError, TypeError) as exc:
                raise SchemaValidationError(
                    "unparseable row in department_sales.csv",
                    path=source_path,
                    row=row,
                    cause=str(exc),
                ) from exc


def _check_field_count(
    row: dict, header_len: int, path: str, line: int, filename: str,
) -> None:
    """Reject a data row whose field count differs from the header.

    csv.DictReader fills missing trailing fields with None and collects
    extra ones under the key None, so a truncated or padded row would
    otherwise parse: a cut-off last field becomes NaN, a number cut mid
    field reads as a smaller number.
    """
    if None in row or None in row.values():
        extra = row.get(None) or []
        missing = sum(1 for v in row.values() if v is None)
        raise SchemaValidationError(
            f"row in {filename} has the wrong field count",
            path=path,
            line=line,
            header_fields=header_len,
            row_fields=header_len - missing + len(extra),
        )


def _parse_optional_float(raw: str) -> float:
    """Parse a CSV cell as float, treating blank/"nan" as NaN."""
    if raw is None:
        return float("nan")
    stripped = raw.strip()
    if not stripped or stripped.lower() == "nan":
        return float("nan")
    return float(stripped)
