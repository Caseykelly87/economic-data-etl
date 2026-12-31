"""Detect again the flags of dates whose look-back windows changed.

Two rules read history: ``revenue_zscore_28d`` takes each store's
previous ``window_days`` rows (28) and ``yoy_comp`` the row 364 days
earlier. When a load replaces dates inside the loaded window, the flags
already stored for later dates were detected with the old values in
their windows. :func:`dependent_ranges` finds those dates and
:func:`redetect_range` detects them again from the rows in the database,
so the stored flags always equal one batch detection over the stored
rows. The department rules judge each store-day on its own rows and
need no history.

Only dates whose flags actually change are written: their flags are
replaced, under the run's ``load_id`` and in batch order, and their
store and department rows take the run's ``load_id`` too, so every row
of a date still carries one run id. The marts and the API tell what is
current from the newest ``load_id`` (the warehouse's ``landing_load_id``
and the API's mart currency check, and the summaries' own inputs), and
the incremental marts rebuild a date when its ``load_id`` moves. Store
and department values are never changed here.

Everything runs inside the caller's transaction, which holds the load
advisory lock (:func:`src.grocery_load.take_load_lock`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import pandas as pd
import structlog
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection

from src.detect_rules import HISTORY_DAYS, YOY_LAG_DAYS, detect_range
from src.exceptions import DatabaseLoadError
from src.schemas import ANOMALY_FLAG_COLUMNS, DEPARTMENT_DAILY_METRICS_COLUMNS

log = structlog.get_logger(__name__)

# revenue_zscore_28d's window when the rules config does not set one.
DEFAULT_ZSCORE_WINDOW = 28


@dataclass
class RedetectCounts:
    """What a re-detection changed."""

    dates: int = 0
    flags_added: int = 0
    flags_removed: int = 0

    def __iadd__(self, other: RedetectCounts) -> RedetectCounts:
        self.dates += other.dates
        self.flags_added += other.flags_added
        self.flags_removed += other.flags_removed
        return self

    def describe(self) -> str:
        return (
            f"re-detected {self.dates} later date(s): "
            f"{self.flags_added} flag(s) added, {self.flags_removed} removed"
        )


def zscore_window(rules_config: dict) -> int:
    """The number of prior rows ``revenue_zscore_28d`` reads. Revisions
    cannot change it (it is not a revisable rule), so the ``rules`` block
    holds it."""
    rule = rules_config.get("rules", {}).get("revenue_zscore_28d", {})
    return int(rule.get("window_days", DEFAULT_ZSCORE_WINDOW))


def merge_ranges(ranges: list[tuple[date, date]]) -> list[tuple[date, date]]:
    """Sort ``ranges`` and join those that overlap or touch."""
    merged: list[tuple[date, date]] = []
    for start, end in sorted(r for r in ranges if r[0] <= r[1]):
        if merged and start <= merged[-1][1] + timedelta(days=1):
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def dependent_ranges(
    conn: Connection, start: date, end: date, window: int,
) -> list[tuple[date, date]]:
    """The loaded dates after ``start..end`` whose flags read a row inside it.

    * ``revenue_zscore_28d``: for each store with a row in the range, its
      next ``window`` rows after ``end``. A store has a row every day it
      trades, so this is normally ``end + 1`` to ``end + window``.
    * ``yoy_comp``: ``start + 364`` to ``end + 364``.

    Dates after the last loaded date and dates inside ``start..end`` are
    left out (the load itself detects those). Returns merged ranges in
    date order.
    """
    last = conn.execute(
        text("SELECT max(date) FROM grocery.store_daily_metrics")
    ).scalar_one()
    if last is None or last <= end:
        return []
    ranges: list[tuple[date, date]] = []
    zscore_end = conn.execute(text("""
        SELECT max(date) FROM (
            SELECT date, row_number() OVER (PARTITION BY store_id ORDER BY date) AS n
            FROM grocery.store_daily_metrics
            WHERE date > :end AND store_id IN (
                SELECT DISTINCT store_id FROM grocery.store_daily_metrics
                WHERE date BETWEEN :start AND :end
            )
        ) AS following
        WHERE n <= :window
    """), {"start": start, "end": end, "window": window}).scalar_one()
    if zscore_end is not None:
        ranges.append((end + timedelta(days=1), zscore_end))
    yoy_start = max(start + timedelta(days=YOY_LAG_DAYS), end + timedelta(days=1))
    yoy_end = min(end + timedelta(days=YOY_LAG_DAYS), last)
    if yoy_start <= yoy_end:
        ranges.append((yoy_start, yoy_end))
    return merge_ranges(ranges)


# ---------------------------------------------------------------------------
# Reads, typed like the batch transform's frames
# ---------------------------------------------------------------------------


def _frame(rows: Sequence[Any], columns: tuple[str, ...], types: dict[str, str]) -> pd.DataFrame:
    df = pd.DataFrame(rows, columns=list(columns))
    df = df.astype(types)
    df["date"] = df["date"].astype(object)
    return df


def read_department_rows(conn: Connection, start: date, end: date) -> pd.DataFrame:
    """Department rows of ``start..end`` in load order (duplicates kept)."""
    result = conn.execute(text(
        "SELECT date, store_id, department_id, net_sales, transactions, units_sold, "
        "gross_margin_pct FROM grocery.department_daily_metrics "
        "WHERE date BETWEEN :start AND :end ORDER BY date, line_no"
    ), {"start": start, "end": end})
    return _frame(result.fetchall(), DEPARTMENT_DAILY_METRICS_COLUMNS, {
        "store_id": "int64", "department_id": "int64", "net_sales": "float64",
        "transactions": "int64", "units_sold": "int64", "gross_margin_pct": "float64",
    })


def read_flags(conn: Connection, start: date, end: date) -> pd.DataFrame:
    """Stored flags of ``start..end`` in load order."""
    result = conn.execute(text(
        "SELECT date, store_id, rule_id, actual_value, expected_low, expected_high, "
        "distance_from_band, severity_score, severity_level FROM grocery.anomaly_flags "
        "WHERE date BETWEEN :start AND :end ORDER BY date, line_no"
    ), {"start": start, "end": end})
    return _frame(result.fetchall(), ANOMALY_FLAG_COLUMNS, {
        "store_id": "int64", "actual_value": "float64", "expected_low": "float64",
        "expected_high": "float64", "distance_from_band": "float64",
        "severity_score": "float64",
    })


def read_dim_stores(conn: Connection) -> pd.DataFrame:
    """The store columns detection reads."""
    rows = conn.execute(text(
        "SELECT store_id, base_daily_revenue, trade_area_profile FROM grocery.dim_stores "
        "ORDER BY store_id"
    )).fetchall()
    df = pd.DataFrame(rows, columns=["store_id", "base_daily_revenue", "trade_area_profile"])
    return df.astype({"store_id": "int64", "base_daily_revenue": "float64"})


def read_promotions(conn: Connection) -> pd.DataFrame:
    """The stored promotion schedule, typed like the sim's file."""
    rows = conn.execute(text(
        "SELECT department_id, start_date, end_date FROM grocery.promotions "
        "ORDER BY department_id, start_date, end_date"
    )).fetchall()
    df = pd.DataFrame(rows, columns=["department_id", "start_date", "end_date"])
    return df.astype({"department_id": "int64"})


# ---------------------------------------------------------------------------
# Re-detection
# ---------------------------------------------------------------------------


def _by_date(flags: pd.DataFrame) -> dict[date, list[tuple]]:
    out: dict[date, list[tuple]] = {}
    for row in flags.itertuples(index=False, name=None):
        out.setdefault(row[0], []).append(row)
    return out


def redetect_range(
    conn: Connection, run_id: int, start: date, end: date, rules_config: dict,
) -> RedetectCounts:
    """Detect ``start..end`` again from the database and rewrite the dates
    whose flags differ from the stored ones.

    History is the stored store rows of the :data:`HISTORY_DAYS` days
    before ``start``; the range's own store and department rows, the
    stores and the promotion schedule come from the database as well.
    """
    # Imported here: grocery_load imports this module.
    from src.grocery_load import anomaly_flags, copy_rows, read_store_rows

    promotions = read_promotions(conn)
    margin_enabled = rules_config.get("rules", {}).get("gross_margin_band", {}).get(
        "enabled", False,
    )
    if margin_enabled and promotions.empty:
        # load-canonical stores no schedule; judging margins without it
        # would flag every promoted department.
        raise DatabaseLoadError(
            "the promotion schedule is not loaded, so gross_margin_band cannot be "
            "judged; load a date from a sim tree first",
            start=start.isoformat(), end=end.isoformat(),
        )
    store_df = read_store_rows(conn, before=end + timedelta(days=1), since=start)
    department_df = read_department_rows(conn, start, end)
    history = read_store_rows(conn, before=start, since=start - timedelta(days=HISTORY_DAYS))
    fresh = detect_range(
        history, store_df, department_df, read_dim_stores(conn), rules_config,
        start=start, end=end, promotions_df=promotions,
    )
    stored = _by_date(read_flags(conn, start, end))
    wanted = _by_date(fresh)
    changed = sorted(d for d in stored.keys() | wanted.keys() if stored.get(d) != wanted.get(d))
    counts = RedetectCounts()
    if not changed:
        return counts
    for d in changed:
        old, new = set(stored.get(d, [])), set(wanted.get(d, []))
        counts.flags_added += len(new - old)
        counts.flags_removed += len(old - new)
    counts.dates = len(changed)
    params = {"dates": changed, "run": run_id}
    conn.execute(
        text("DELETE FROM grocery.anomaly_flags WHERE date IN :dates")
        .bindparams(bindparam("dates", expanding=True)),
        params,
    )
    copy_rows(
        conn, anomaly_flags, fresh[fresh["date"].isin(changed)].reset_index(drop=True),
        ANOMALY_FLAG_COLUMNS, run_id,
    )
    for table in ("store_daily_metrics", "department_daily_metrics"):
        conn.execute(
            text(f"UPDATE grocery.{table} SET load_id = :run WHERE date IN :dates")
            .bindparams(bindparam("dates", expanding=True)),
            params,
        )
    log.info(
        "flags_redetected", run_id=run_id, start=start.isoformat(), end=end.isoformat(),
        dates=counts.dates, flags_added=counts.flags_added, flags_removed=counts.flags_removed,
    )
    return counts


def redetect_dependents(
    conn: Connection, run_id: int, start: date, end: date, rules_config: dict,
) -> RedetectCounts:
    """After ``start..end`` was written, detect again every later loaded
    date whose look-back windows read it (:func:`dependent_ranges`)."""
    counts = RedetectCounts()
    for range_start, range_end in dependent_ranges(
        conn, start, end, zscore_window(rules_config),
    ):
        counts += redetect_range(conn, run_id, range_start, range_end, rules_config)
    return counts


def flag_counts_by_rule(conn: Connection, start: date, end: date) -> dict[str, int]:
    """Stored flags of ``start..end`` per rule."""
    rows = conn.execute(text(
        "SELECT rule_id, count(*) FROM grocery.anomaly_flags "
        "WHERE date BETWEEN :start AND :end GROUP BY rule_id ORDER BY rule_id"
    ), {"start": start, "end": end}).fetchall()
    return {str(rule): int(n) for rule, n in rows}


def triage_rows_without_flag(conn: Connection, start: date, end: date) -> int | None:
    """Triage rows of ``start..end`` whose flag is not in the landing
    flags; None on a database without the triage schema. Nothing here
    deletes them: they show as orphans once the marts are rebuilt."""
    exists = conn.execute(
        text("SELECT to_regclass('triage.exception_triage') IS NOT NULL")
    ).scalar_one()
    if not exists:
        return None
    return int(conn.execute(text("""
        SELECT count(*) FROM triage.exception_triage t
        WHERE t.flag_date BETWEEN :start AND :end AND NOT EXISTS (
            SELECT 1 FROM grocery.anomaly_flags f
            WHERE f.date = t.flag_date AND f.store_id = t.store_id AND f.rule_id = t.rule_id
        )
    """), {"start": start, "end": end}).scalar_one())


@dataclass
class RedetectReport:
    """What :func:`redetect_window` found and changed."""

    start: date
    end: date
    chain_id: str | None
    counts: RedetectCounts
    flags_written: int
    by_rule: dict[str, tuple[int, int]]
    triage_rows_without_flag: int | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "chain_id": self.chain_id,
            "dates_changed": self.counts.dates,
            "flags_added": self.counts.flags_added,
            "flags_removed": self.counts.flags_removed,
            "flags_by_rule": {
                rule: {"before": before, "after": after}
                for rule, (before, after) in self.by_rule.items()
            },
            "triage_rows_without_flag": self.triage_rows_without_flag,
        }


def redetect_window(
    conn: Connection, run_id: int, start: date, end: date, rules_config: dict,
    chain_id: str | None,
) -> RedetectReport:
    """Detect ``start..end`` again inside the caller's transaction, which
    holds the load lock, and report the flag counts per rule before and
    after. ``start..end`` must lie inside the loaded dates."""
    from src.grocery_load import loaded_date_bounds

    first, last = loaded_date_bounds(conn)
    if first is None or last is None or start < first or end > last or end < start:
        raise DatabaseLoadError(
            "redetect range must lie inside the loaded dates",
            start=start.isoformat(), end=end.isoformat(),
            first_loaded=first.isoformat() if first else None,
            last_loaded=last.isoformat() if last else None,
        )
    before = flag_counts_by_rule(conn, start, end)
    counts = redetect_range(conn, run_id, start, end, rules_config)
    after = flag_counts_by_rule(conn, start, end)
    written = int(conn.execute(
        text("SELECT count(*) FROM grocery.anomaly_flags WHERE load_id = :run"),
        {"run": run_id},
    ).scalar_one())
    return RedetectReport(
        start=start, end=end, chain_id=chain_id, counts=counts, flags_written=written,
        by_rule={
            rule: (before.get(rule, 0), after.get(rule, 0))
            for rule in sorted(before.keys() | after.keys())
        },
        triage_rows_without_flag=triage_rows_without_flag(conn, start, end),
    )
