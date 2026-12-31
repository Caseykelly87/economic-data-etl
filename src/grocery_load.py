"""Write the grocery pipeline's output to the Postgres landing tables.

This is a second sink on the same ingest, validate and detect code that
writes the canonical parquet files; nothing here recomputes a metric.
For a range of business dates it:

1. reads those date folders from a sim output tree
   (:func:`src.sim_cli.build_outputs` with ``dates``),
2. reads the store rows of the 364 days before the range as detection
   history and runs :func:`src.detect_rules.detect_range`,
3. in one transaction, deletes the range's rows from the three daily
   tables and bulk-loads the new ones with ``COPY``, upserts
   ``grocery.dim_stores`` and replaces ``grocery.promotions`` only when
   the schedule differs from the stored one.

Each row carries ``load_id`` (the ``ops.pipeline_runs.run_id`` of the
run that wrote it) and ``line_no`` (its 0-based position within its date
in the order the batch transform emits rows), so ``ORDER BY date,
line_no`` gives back the canonical row order.

Loads are serialised with a transaction-level advisory lock, so two
loads cannot interleave their deletes and inserts for the same date.
"""

from __future__ import annotations

import io
import math
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import pandas as pd
import structlog
from sqlalchemy import (
    BigInteger,
    Column,
    Date,
    Float,
    Integer,
    MetaData,
    Table,
    Text,
    delete,
    insert,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError

from src.detect_rules import HISTORY_DAYS, detect_range
from src.exceptions import DatabaseLoadError
from src.redetect import RedetectCounts, redetect_dependents
from src.schemas import (
    ANOMALY_FLAG_COLUMNS,
    DEPARTMENT_DAILY_METRICS_COLUMNS,
    DIM_STORES_FULL_COLUMNS,
    STORE_DAILY_METRICS_COLUMNS,
)
from src.sim_cli import (
    DEPARTMENT_OUTPUT_FILENAME,
    DIM_STORES_OUTPUT_FILENAME,
    OUTPUT_FILENAME,
    build_dim_stores_frame,
    build_outputs,
)
from src.sim_ingest import date_range, load_dim_stores, load_promotions

log = structlog.get_logger(__name__)

# One key for every grocery load; pg_advisory_xact_lock holds it until
# the transaction ends.
ADVISORY_LOCK_KEY = 0x4B534752  # "KSGR" in ASCII
# Held for the whole of a command run (session level), so a row still at
# 'running' while nobody holds it belongs to a process that died.
RUN_LOCK_KEY = 0x4B535255  # "KSRU" in ASCII
# ops.pipeline_runs.detail is cut to this length.
DETAIL_MAX_CHARS = 500
# How a missing value is spelled in the COPY payload. Not the CSV default
# (an empty field), so an empty string can never turn into NULL.
COPY_NULL = r"\N"
# What started a run: a short token, the same rule as the trigger
# column's check constraint.
TRIGGER_PATTERN = re.compile(r"[a-z0-9_-]{1,32}")
# The chain the committed canonical files were generated for.
CANONICAL_CHAIN_ID = "reference-8"


class RunInProgressError(DatabaseLoadError):
    """Another grocery load command holds the run lock."""

_metadata = MetaData()

store_daily_metrics = Table(
    "store_daily_metrics", _metadata,
    Column("date", Date), Column("store_id", Integer), Column("total_sales", Float),
    Column("transaction_count", Integer), Column("avg_basket_size", Float),
    Column("labor_cost_pct", Float), Column("load_id", BigInteger), Column("line_no", Integer),
    schema="grocery",
)
department_daily_metrics = Table(
    "department_daily_metrics", _metadata,
    Column("date", Date), Column("store_id", Integer), Column("department_id", Integer),
    Column("net_sales", Float), Column("transactions", Integer), Column("units_sold", Integer),
    Column("gross_margin_pct", Float), Column("load_id", BigInteger), Column("line_no", Integer),
    schema="grocery",
)
anomaly_flags = Table(
    "anomaly_flags", _metadata,
    Column("date", Date), Column("store_id", Integer), Column("rule_id", Text),
    Column("actual_value", Float), Column("expected_low", Float), Column("expected_high", Float),
    Column("distance_from_band", Float), Column("severity_score", Float),
    Column("severity_level", Text), Column("load_id", BigInteger), Column("line_no", Integer),
    schema="grocery",
)
dim_stores = Table(
    "dim_stores", _metadata,
    Column("store_id", Integer, primary_key=True), Column("store_name", Text),
    Column("street", Text), Column("subdivision", Text), Column("city", Text),
    Column("zip", Text), Column("county_fips", Text), Column("trade_area_profile", Text),
    Column("sqft", Integer), Column("open_date", Date), Column("base_daily_revenue", Float),
    Column("close_date", Date), Column("region", Text),
    schema="grocery",
)
promotions = Table(
    "promotions", _metadata,
    Column("department_id", Integer), Column("start_date", Date), Column("end_date", Date),
    Column("load_id", BigInteger),
    schema="grocery",
)

DAILY_TABLES = (store_daily_metrics, department_daily_metrics, anomaly_flags)


@dataclass
class LoadCounts:
    """Rows written by one load, and what re-detecting later dates
    changed (:mod:`src.redetect`)."""

    store: int = 0
    department: int = 0
    flags: int = 0
    redetected: RedetectCounts = field(default_factory=RedetectCounts)

    def __iadd__(self, other: LoadCounts) -> LoadCounts:
        self.store += other.store
        self.department += other.department
        self.flags += other.flags
        self.redetected += other.redetected
        return self


# ---------------------------------------------------------------------------
# Run bookkeeping (each call commits on its own, so a failed load is still
# recorded after its data transaction rolls back)
# ---------------------------------------------------------------------------


@contextmanager
def run_lock(engine: Engine) -> Iterator[None]:
    """Hold the session-level run lock for the duration of a command.

    Raises :class:`RunInProgressError` at once when another command holds
    it. The lock is released when the block exits, and Postgres releases
    it by itself if the process dies.
    """
    conn = engine.connect()
    try:
        got = conn.execute(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": RUN_LOCK_KEY},
        ).scalar_one()
        conn.commit()
        if not got:
            raise RunInProgressError("another grocery load is running")
        try:
            yield
        finally:
            try:
                conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": RUN_LOCK_KEY})
                conn.commit()
            except Exception:  # noqa: BLE001 - closing the connection releases it too
                pass
    finally:
        conn.close()


def check_trigger(trigger: str | None) -> str | None:
    """Return ``trigger`` if it is None or a valid name, else raise
    :class:`ValueError` saying what a trigger may be."""
    if trigger is not None and not TRIGGER_PATTERN.fullmatch(trigger):
        raise ValueError(
            f"trigger {trigger!r} must be 1 to 32 lower-case letters, digits, "
            "hyphens or underscores (for example github-schedule or cloud-scheduler)"
        )
    return trigger


def start_run(engine: Engine, trigger: str | None = None) -> int:
    """Insert a ``running`` row in ``ops.pipeline_runs`` and return its id.

    ``trigger`` (what started the run, or None) is written now, so a run
    that fails or dies still says what started it. It is checked with
    :func:`check_trigger` before any SQL runs.

    Call it while holding :func:`run_lock`. Any row still at ``running``
    then belongs to a process that died without closing it, so it is
    closed first as ``failed`` with detail ``abandoned``.
    """
    check_trigger(trigger)
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE ops.pipeline_runs SET status = 'failed', finished_at = :now, "
                "detail = 'abandoned' WHERE status = 'running'"
            ),
            {"now": datetime.now(timezone.utc)},
        )
        run_id = conn.execute(
            text(
                "INSERT INTO ops.pipeline_runs (started_at, status, trigger) "
                "VALUES (:now, 'running', :trigger) RETURNING run_id"
            ),
            {"now": datetime.now(timezone.utc), "trigger": trigger},
        ).scalar_one()
    return int(run_id)


def record_run_progress(
    engine: Engine,
    run_id: int,
    *,
    date_from: date | None,
    date_to: date | None,
    counts: LoadCounts,
    chain_id: str | None,
) -> None:
    """Write what a run has committed onto its row, which stays
    ``running``.

    Called before work that runs after the grocery commit (the macro
    refresh), so a process killed there leaves a row that already names
    its dates and chain when the next run closes it as abandoned.
    """
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE ops.pipeline_runs SET business_date_from = :date_from, "
                "business_date_to = :date_to, rows_store = :rows_store, "
                "rows_department = :rows_department, rows_flags = :rows_flags, "
                "chain_id = :chain_id WHERE run_id = :run_id"
            ),
            {
                "date_from": date_from, "date_to": date_to,
                "rows_store": counts.store, "rows_department": counts.department,
                "rows_flags": counts.flags, "chain_id": chain_id, "run_id": run_id,
            },
        )


def finish_run(
    engine: Engine,
    run_id: int,
    *,
    status: str,
    date_from: date | None,
    date_to: date | None,
    counts: LoadCounts,
    macro_status: str | None,
    detail: str | None,
    chain_id: str | None = None,
) -> None:
    """Close a run row with its outcome and the chain its input was
    generated for. ``detail`` is cut to :data:`DETAIL_MAX_CHARS`."""
    if detail is not None and len(detail) > DETAIL_MAX_CHARS:
        detail = detail[: DETAIL_MAX_CHARS - 3] + "..."
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE ops.pipeline_runs SET finished_at = :now, status = :status, "
                "business_date_from = :date_from, business_date_to = :date_to, "
                "rows_store = :rows_store, rows_department = :rows_department, "
                "rows_flags = :rows_flags, macro_status = :macro_status, detail = :detail, "
                "chain_id = :chain_id WHERE run_id = :run_id"
            ),
            {
                "now": datetime.now(timezone.utc), "status": status,
                "date_from": date_from, "date_to": date_to,
                "rows_store": counts.store, "rows_department": counts.department,
                "rows_flags": counts.flags, "macro_status": macro_status,
                "detail": detail, "chain_id": chain_id, "run_id": run_id,
            },
        )


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------


def loaded_date_bounds(conn: Connection) -> tuple[date | None, date | None]:
    """First and last date in ``grocery.store_daily_metrics`` (None, None when empty)."""
    row = conn.execute(
        text("SELECT min(date), max(date) FROM grocery.store_daily_metrics")
    ).one()
    return row[0], row[1]


def loaded_chain_id(conn: Connection) -> str | None:
    """The chain the database holds.

    The chain of the latest run that recorded one and either succeeded or
    committed dates (``run-daily`` keeps the dates it loaded before a
    failure; a refused run commits none). With no such run but store rows
    present, the history predates runs recording their chain, and every
    load then was of the reference chain the canonical files come from,
    so it is :data:`CANONICAL_CHAIN_ID`. None only for a database with no
    grocery history.
    """
    recorded = conn.execute(text(
        "SELECT chain_id FROM ops.pipeline_runs WHERE chain_id IS NOT NULL "
        "AND (status = 'succeeded' OR business_date_from IS NOT NULL) "
        "ORDER BY run_id DESC LIMIT 1"
    )).scalar_one_or_none()
    if recorded is not None:
        return str(recorded)
    has_history = conn.execute(
        text("SELECT EXISTS (SELECT 1 FROM grocery.store_daily_metrics)")
    ).scalar_one()
    return CANONICAL_CHAIN_ID if has_history else None


def check_chain_allowed(conn: Connection, chain_id: str | None) -> None:
    """Refuse input generated for another chain than the database holds
    (:func:`loaded_chain_id`).

    Two chains' store ids overlap (both start at 1), so their rows would
    mix in one history. Input that names no chain (an older sim tree) is
    let through, as is any chain onto a database with no grocery history.
    """
    loaded = loaded_chain_id(conn)
    if chain_id is not None and loaded is not None and chain_id != loaded:
        raise DatabaseLoadError(
            f"input is for another chain than the database holds: the input is "
            f"{chain_id}, the database holds {loaded}",
            database_chain=loaded, input_chain=chain_id,
        )


def read_store_rows(
    conn: Connection, before: date, since: date | None = None,
) -> pd.DataFrame:
    """The loaded store rows dated before ``before`` (and on or after
    ``since``, when given), in load order, typed like the batch
    transform's frame."""
    result = conn.execute(
        text(
            "SELECT date, store_id, total_sales, transaction_count, avg_basket_size, "
            "labor_cost_pct FROM grocery.store_daily_metrics "
            "WHERE date < :before AND (CAST(:since AS date) IS NULL OR date >= :since) "
            "ORDER BY date, line_no"
        ),
        {"before": before, "since": since},
    )
    df = pd.DataFrame(result.fetchall(), columns=list(STORE_DAILY_METRICS_COLUMNS))
    return _type_store_frame(df)


def _type_store_frame(df: pd.DataFrame) -> pd.DataFrame:
    df = df.astype({
        "store_id": "int64",
        "total_sales": "float64",
        "transaction_count": "int64",
        "avg_basket_size": "float64",
        "labor_cost_pct": "float64",
    })
    df["date"] = df["date"].astype(object)
    return df


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------


def _clean(value: Any) -> Any:
    """NaN becomes NULL; numpy scalars become Python values."""
    if value is None:
        return None
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def landing_csv(df: pd.DataFrame, columns: tuple[str, ...], run_id: int) -> str:
    """The frame as CSV for ``COPY ... FROM STDIN``: ``columns`` in order,
    then ``load_id`` and ``line_no`` (0-based within date, in frame order).

    pandas writes each float in its shortest form that parses back to the
    same bits (``repr``), and NaN as :data:`COPY_NULL`, so the database
    holds exactly the frame's values.
    """
    out = df.loc[:, list(columns)].copy()
    out["load_id"] = run_id
    out["line_no"] = df.groupby("date", sort=False).cumcount().to_numpy()
    return out.to_csv(index=False, header=False, na_rep=COPY_NULL, lineterminator="\n")


def copy_rows(
    conn: Connection, table: Table, df: pd.DataFrame, columns: tuple[str, ...], run_id: int,
) -> int:
    """Stream ``df`` into ``table`` with one ``COPY`` on the transaction's
    own connection; returns the row count.

    The cursor is the driver's own, so a COPY the database refuses raises
    a driver error. It is wrapped as the SQLAlchemy error the row insert
    would have raised (``DataError``, ``IntegrityError``, ...), so callers
    handle both paths alike; the driver's message, which quotes the
    refused value, stays on ``orig`` and is never logged.
    """
    if df.empty:
        return 0
    payload = landing_csv(df, columns, run_id)
    target = ", ".join((*columns, "load_id", "line_no"))
    sql = (
        f"COPY {table.schema}.{table.name} ({target}) FROM STDIN "
        f"WITH (FORMAT csv, NULL '{COPY_NULL}')"
    )
    driver_error = conn.dialect.loaded_dbapi.Error
    cursor = conn.connection.dbapi_connection.cursor()  # type: ignore[union-attr]
    try:
        cursor.copy_expert(sql, io.StringIO(payload))
    except driver_error as exc:
        raise DBAPIError.instance(
            sql, None, exc, driver_error, dialect=conn.dialect,
        ) from None
    finally:
        cursor.close()
    return len(df)


def take_load_lock(conn: Connection) -> None:
    """Take the transaction-level advisory lock that serialises loads."""
    conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": ADVISORY_LOCK_KEY})


def check_range_allowed(conn: Connection, start: date, end: date) -> None:
    """Refuse a load that would start before the loaded dates or leave a
    hole after them.

    Detection reads the earlier store rows as history, so loading a date
    before the first loaded one would change the history of dates already
    detected, and a hole would shift both look-back windows. Replacing
    dates inside the loaded window, or appending right after it, is
    allowed.
    """
    first, last = loaded_date_bounds(conn)
    if first is None or last is None:
        return
    if start < first:
        raise DatabaseLoadError(
            "range starts before the first loaded date",
            start=start.isoformat(), first_loaded=first.isoformat(),
        )
    if start > last + timedelta(days=1):
        raise DatabaseLoadError(
            "range would leave a hole after the last loaded date",
            start=start.isoformat(), last_loaded=last.isoformat(),
        )
    if end < start:
        raise DatabaseLoadError(
            "range ends before it starts", start=start.isoformat(), end=end.isoformat(),
        )


def replace_dates(
    conn: Connection,
    run_id: int,
    start: date,
    end: date,
    store_df: pd.DataFrame,
    department_df: pd.DataFrame,
    flags_df: pd.DataFrame,
) -> LoadCounts:
    """Delete ``start..end`` from the three daily tables and bulk-load the
    frames, inside the caller's transaction."""
    for table in DAILY_TABLES:
        conn.execute(delete(table).where(table.c.date.between(start, end)))
    batches = (
        (store_daily_metrics, store_df, STORE_DAILY_METRICS_COLUMNS),
        (department_daily_metrics, department_df, DEPARTMENT_DAILY_METRICS_COLUMNS),
        (anomaly_flags, flags_df, ANOMALY_FLAG_COLUMNS),
    )
    written = [copy_rows(conn, table, df, columns, run_id) for table, df, columns in batches]
    return LoadCounts(store=written[0], department=written[1], flags=written[2])


def _code_text(value: Any) -> str | None:
    """A ZIP or county FIPS code as 5-character zero-padded text.

    pandas reads a code column with a gap (a store without a place) as
    floats, so 63122 arrives as 63122.0 and must not become "63122.0".
    """
    if value is None:
        return None
    if isinstance(value, float):
        value = int(value)
    return str(value).zfill(5)


def _as_date(value: Any) -> date | None:
    if value is None or isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def dim_stores_records(df: pd.DataFrame) -> list[dict]:
    """dim_stores rows typed for the table: ZIP and county FIPS become
    5-character zero-padded text, the open and close dates dates, and an
    empty cell NULL."""
    rows = []
    for values in df[list(DIM_STORES_FULL_COLUMNS)].itertuples(index=False, name=None):
        row = {c: _clean(v) for c, v in zip(DIM_STORES_FULL_COLUMNS, values)}
        for code in ("zip", "county_fips"):
            row[code] = _code_text(row[code])
        for column in ("open_date", "close_date"):
            row[column] = _as_date(row[column])
        rows.append(row)
    return rows


def upsert_dim_stores(conn: Connection, df: pd.DataFrame) -> None:
    rows = dim_stores_records(df)
    if not rows:
        return
    stmt = pg_insert(dim_stores).values(rows)
    updates = {c: stmt.excluded[c] for c in DIM_STORES_FULL_COLUMNS if c != "store_id"}
    conn.execute(stmt.on_conflict_do_update(index_elements=["store_id"], set_=updates))


def _promotion_rows(df: pd.DataFrame) -> list[tuple[int, date, date]]:
    return sorted(
        (int(r["department_id"]), r["start_date"], r["end_date"])
        for r in df[["department_id", "start_date", "end_date"]].to_dict("records")
    )


def sync_promotions(conn: Connection, run_id: int, df: pd.DataFrame) -> bool:
    """Make ``grocery.promotions`` hold the schedule in ``df``.

    The schedule is the sim's whole chain-wide calendar, not one day's
    slice, so a load for one date would otherwise rewrite every row. The
    stored rows are compared with the frame first, in the same
    transaction (the caller holds the advisory lock), and nothing is
    written when they match. Returns True when the table was replaced.
    """
    wanted = _promotion_rows(df)
    stored = sorted(tuple(r) for r in conn.execute(
        select(promotions.c.department_id, promotions.c.start_date, promotions.c.end_date)
    ))
    if stored == wanted:
        return False
    conn.execute(delete(promotions))
    if wanted:
        conn.execute(insert(promotions), [
            {"department_id": d, "start_date": s, "end_date": e, "load_id": run_id}
            for d, s, e in wanted
        ])
    return True


# ---------------------------------------------------------------------------
# Loads
# ---------------------------------------------------------------------------


def load_sim_range(
    engine: Engine,
    run_id: int,
    sim_output_root: Path,
    start: date,
    end: date,
    rules_config: dict,
    chain_id: str | None = None,
) -> LoadCounts:
    """Ingest, validate, detect and write ``start..end`` in one transaction.

    Only the requested date folders are read from ``sim_output_root``;
    detection history comes from the database. ``chain_id`` is the chain
    the tree was generated for (its manifest), checked against the one
    the database holds.
    """
    dates = date_range(start, end)
    with engine.begin() as conn:
        take_load_lock(conn)
        check_chain_allowed(conn, chain_id)
        check_range_allowed(conn, start, end)
        outputs = build_outputs(sim_output_root, dates=dates)
        store_df = outputs[OUTPUT_FILENAME]
        department_df = outputs[DEPARTMENT_OUTPUT_FILENAME]
        dim_df = outputs[DIM_STORES_OUTPUT_FILENAME]
        promotions_df = load_promotions(
            Path(sim_output_root) / "promotions" / "promotions.csv"
        )
        # Detection reads back at most HISTORY_DAYS; older rows cannot
        # change a flag, so the read stays the same size as history grows.
        history = read_store_rows(
            conn, before=start, since=start - timedelta(days=HISTORY_DAYS),
        )
        flags = detect_range(
            history, store_df, department_df, dim_df, rules_config,
            start=start, end=end, promotions_df=promotions_df,
        )
        upsert_dim_stores(conn, dim_df)
        sync_promotions(conn, run_id, promotions_df)
        counts = replace_dates(conn, run_id, start, end, store_df, department_df, flags)
        # A range inside the loaded window changes the look-back windows
        # of later dates; detect those again in the same transaction.
        counts.redetected = redetect_dependents(conn, run_id, start, end, rules_config)
    log.info(
        "dates_loaded", run_id=run_id, start=start.isoformat(), end=end.isoformat(),
        rows_store=counts.store, rows_department=counts.department, rows_flags=counts.flags,
    )
    return counts


def refresh_dim_stores(engine: Engine, sim_output_root: Path, chain_id: str) -> int:
    """Upsert ``grocery.dim_stores`` from the sim output's store file.

    For a run with no dates to load: the store dimension still follows
    the sim's current files, so a column a migration cleared, or a store
    renamed in the chain's places, is filled by the next run rather than
    the next new business date. ``chain_id`` is the chain the output
    names (its manifest); it is required, because the check that keeps
    two chains' stores apart needs it, and it is checked against the
    chain the database holds as for a load. Returns the number of stores
    written.

    Raises
    ------
    DatabaseLoadError
        When the database holds another chain.
    SimIngestError
        When the store file is missing or fails validation.
    """
    dim_df = build_dim_stores_frame(load_dim_stores(sim_output_root))
    with engine.begin() as conn:
        take_load_lock(conn)
        check_chain_allowed(conn, chain_id)
        upsert_dim_stores(conn, dim_df)
    log.info("dim_stores_refreshed", stores=len(dim_df), chain_id=chain_id)
    return len(dim_df)


CANONICAL_FILES = {
    "store": "store_daily_metrics.parquet",
    "department": "department_daily_metrics.parquet",
    "dim_stores": "dim_stores.parquet",
    "flags": "anomaly_flags.parquet",
}


def load_canonical(
    engine: Engine, run_id: int, canonical_dir: Path,
) -> tuple[date, date, LoadCounts]:
    """Load the committed canonical parquet files as they are, in one
    transaction. Returns the first and last date and the row counts.

    No detection runs: the flags file is the batch detection output, and
    the tests show a load from the sim tree reproduces it. The canonical
    files hold no promotion schedule (it is detection input, not output),
    so ``grocery.promotions`` stays as it was; the first load from a sim
    tree fills it.
    """
    frames = {}
    for key, name in CANONICAL_FILES.items():
        path = Path(canonical_dir) / name
        if not path.is_file():
            raise DatabaseLoadError("canonical file not found", path=str(path))
        frames[key] = pd.read_parquet(path)
    store_df = frames["store"]
    start, end = min(store_df["date"]), max(store_df["date"])
    with engine.begin() as conn:
        take_load_lock(conn)
        check_chain_allowed(conn, CANONICAL_CHAIN_ID)
        check_range_allowed(conn, start, end)
        upsert_dim_stores(conn, frames["dim_stores"])
        counts = replace_dates(
            conn, run_id, start, end, store_df, frames["department"], frames["flags"],
        )
    log.info(
        "canonical_loaded", run_id=run_id, start=start.isoformat(), end=end.isoformat(),
        rows_store=counts.store, rows_department=counts.department, rows_flags=counts.flags,
    )
    return start, end, counts
