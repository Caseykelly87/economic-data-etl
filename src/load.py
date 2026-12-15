import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from weakref import WeakSet

import pandas as pd
from sqlalchemy import event, text
from sqlalchemy.engine import Connection, Engine

# Macro pipeline uses stdlib logging rather than structlog. The grocery
# pipeline (sim_ingest.py, sim_transform.py, detect_*.py) uses structlog
# directly; the asymmetry is intentional and documented in observability.py.
logger = logging.getLogger(__name__)


# The layered warehouse keeps three schemas: `raw` (landing), `staging`
# (clean/conform), and `public_analytics` (domain marts). All three are
# attached on SQLite and created on PostgreSQL by the same wiring so the
# `<schema>.<table>` SQL syntax is identical across dialects.
WAREHOUSE_SCHEMAS: tuple[str, ...] = ("raw", "staging", "public_analytics")


# Tracks SQLAlchemy engines that have had the SQLite schema-attach connect
# listener wired up. WeakSet so a disposed engine is garbage-collected
# without lingering in this registry.
_wired_engines: WeakSet[Engine] = WeakSet()


@contextmanager
def transaction(bind: Engine | Connection) -> Iterator[Connection]:
    """Yield a connection to write on.

    An Engine gets a transaction of its own that commits when the block
    ends. A Connection is used as it is: its caller owns the transaction
    and commits it, so several writes can succeed or fail together.
    """
    if isinstance(bind, Connection):
        yield bind
    else:
        with bind.begin() as conn:
            yield conn


def _sqlite_schema_target(engine_url, schema: str) -> str:
    """Resolve the file (or :memory:) to attach for a warehouse schema.

    In-memory engines attach another `:memory:` database; the schema lives
    for the engine's lifetime, which matches the test fixture pattern.
    File-based engines attach a sibling file named `<stem>_<schema>.db` next
    to the main database, so persistence semantics match the main file. The
    `raw` schema keeps its historical `<stem>_raw.db` name under this rule.
    """
    db = engine_url.database
    if db in (None, "", ":memory:"):
        return ":memory:"
    main_path = Path(db)
    return (main_path.parent / f"{main_path.stem}_{schema}.db").as_posix()


def _wire_sqlite_schema_attach(engine: Engine) -> None:
    """Register a connect listener that ATTACHes the warehouse schemas.

    SQLite has no native schemas; `raw.<table>` is interpreted as a table
    in an attached database named `raw`. The listener fires on every new
    pooled connection so callers see all three schemas regardless of pool
    churn. Idempotent: tracked via the module-level _wired_engines WeakSet
    so repeated calls on the same engine instance are no-ops without
    attaching an arbitrary attribute to the third-party Engine class.
    """
    if engine in _wired_engines:
        return
    targets = {s: _sqlite_schema_target(engine.url, s) for s in WAREHOUSE_SCHEMAS}

    @event.listens_for(engine, "connect")
    def _attach_schemas(dbapi_conn, _record):
        cur = dbapi_conn.cursor()
        try:
            for schema, target in targets.items():
                cur.execute(f"ATTACH DATABASE '{target}' AS {schema}")
        finally:
            cur.close()

    _wired_engines.add(engine)


def ensure_schemas(engine) -> None:
    """Ensure the raw, staging, and public_analytics schemas exist.

    PostgreSQL: ``CREATE SCHEMA IF NOT EXISTS`` for each, so the layered
    warehouse (raw, staging, marts) has its three zones.
    SQLite: attaches a sibling (or in-memory) database per schema, giving the
    same ``<schema>.<table>`` SQL syntax across dialects.

    Idempotent: safe to call repeatedly on the same engine. Both
    ``ensure_tables_exist`` (raw landing) and ``marts.build_marts`` (staging
    and marts) call this, so either entry point leaves the schemas usable.
    """
    dialect = engine.dialect.name

    if dialect == "sqlite":
        _wire_sqlite_schema_attach(engine)

    with engine.connect() as conn:
        if dialect == "postgresql":
            for schema in WAREHOUSE_SCHEMAS:
                conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
            conn.commit()
            logger.info(
                "warehouse schemas ensured",
                extra={
                    "source": "load",
                    "dialect": dialect,
                    "schemas": ",".join(WAREHOUSE_SCHEMAS),
                },
            )
        elif dialect == "sqlite":
            # Safety net: if a connection from the pool predated the listener
            # (e.g. ensure_schemas is called after the engine was already
            # connected elsewhere), attach on the current connection too.
            attached = {row[1] for row in conn.execute(text("PRAGMA database_list"))}
            for schema in WAREHOUSE_SCHEMAS:
                if schema not in attached:
                    target = _sqlite_schema_target(engine.url, schema)
                    conn.execute(text(f"ATTACH DATABASE '{target}' AS {schema}"))
            logger.info(
                "warehouse schemas attached",
                extra={
                    "source": "load",
                    "dialect": dialect,
                    "schemas": ",".join(WAREHOUSE_SCHEMAS),
                },
            )


def ensure_tables_exist(engine) -> None:
    """Create the warehouse schemas and the two raw tables if missing.

    Ensures all three schemas (raw, staging, marts) via ``ensure_schemas``,
    then creates the raw landing tables. The staging and mart tables are
    created and populated by ``marts.build_marts`` as a later pipeline stage.

    Idempotent: safe to call repeatedly on the same engine.
    """
    ensure_schemas(engine)

    with engine.connect() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS raw.fact_economic_observations (
                series_id   TEXT NOT NULL,
                series_name TEXT NOT NULL,
                date        TEXT NOT NULL,
                value       DOUBLE PRECISION,
                source      TEXT NOT NULL,
                PRIMARY KEY (series_id, date)
            )
        """))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS raw.dim_series (
                series_id   TEXT PRIMARY KEY,
                series_name TEXT NOT NULL,
                source      TEXT NOT NULL,
                frequency   TEXT
            )
        """))
        if engine.dialect.name == "sqlite":
            # A SQLite file made before the column existed gets it here;
            # on Postgres the migrations add it (revision 0006).
            columns = {row[1] for row in conn.execute(text("PRAGMA raw.table_info(dim_series)"))}
            if "frequency" not in columns:
                conn.execute(text("ALTER TABLE raw.dim_series ADD COLUMN frequency TEXT"))
        conn.commit()


def latest_observation_dates(engine, source: str) -> dict[str, str]:
    """Return ``{series_id: latest loaded date}`` for one source.

    This is the incremental watermark for extraction: it comes from the
    table the data is loaded into, so an empty or new database has no
    watermark and the next fetch pulls full history. Series with no rows
    are absent from the result.
    """
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT series_id, MAX(date) FROM raw.fact_economic_observations "
                "WHERE source = :source GROUP BY series_id"
            ),
            {"source": source},
        ).fetchall()
    return {series_id: str(latest)[:10] for series_id, latest in rows if latest}


def _nan_equal(a, b) -> bool:
    """True when both values are NaN, or both are numerically equal."""
    a_nan = pd.isna(a)
    b_nan = pd.isna(b)
    if a_nan and b_nan:
        return True
    if a_nan or b_nan:
        return False
    return abs(float(a) - float(b)) < 1e-9


def _to_date_str(value) -> str:
    return pd.Timestamp(value).strftime("%Y-%m-%d")


def upsert_observations(df: pd.DataFrame, bind: Engine | Connection) -> dict:
    """
    Upsert a fact DataFrame into raw.fact_economic_observations.

    Primary key: (series_id, date).
    NaN values are stored as NULL. When the batch holds the same key more
    than once, the last row wins and the others are dropped before the
    diff, so the insert cannot break the primary key.

    ``bind`` is an Engine (the upsert commits on its own) or a Connection
    (the upsert joins the caller's transaction and the caller commits).

    Returns
    -------
    dict with keys: inserted, updated, unchanged
    """
    stats = {"inserted": 0, "updated": 0, "unchanged": 0}

    df = df.assign(_key_date=df["date"].map(_to_date_str))
    df = df.drop_duplicates(subset=["series_id", "_key_date"], keep="last")
    df = df.drop(columns="_key_date")

    # Diffs incoming rows against the full fact table pulled into memory:
    # the whole table is read, then iterrows() builds a per-row lookup. Cost
    # is O(table size) in time and memory on every run, no matter how few
    # rows are actually new. Correct and fast for the macro series' size
    # (low thousands of rows). Ceiling: once the fact table reaches the high
    # tens of thousands to hundreds of thousands of rows, this full-table
    # read dominates the run, and the fix is a database-side upsert
    # (INSERT ... ON CONFLICT (series_id, date) DO UPDATE) so Postgres does
    # the diffing and no full table crosses into Python. The platform's
    # small-data ceilings are recorded in the API repo at
    # economic-data-api/docs/scale_and_performance.md; this is the load-side
    # analogue.
    with transaction(bind) as conn:
        existing = pd.read_sql(
            "SELECT series_id, date, value FROM raw.fact_economic_observations", conn
        )

        existing_map = {
            (row["series_id"], str(row["date"])[:10]): row["value"]
            for _, row in existing.iterrows()
        }

        to_insert = []
        to_update = []

        for _, row in df.iterrows():
            key = (row["series_id"], _to_date_str(row["date"]))
            if key not in existing_map:
                to_insert.append(row)
                stats["inserted"] += 1
            elif _nan_equal(row["value"], existing_map[key]):
                stats["unchanged"] += 1
            else:
                to_update.append(row)
                stats["updated"] += 1

        if to_insert:
            insert_df = pd.DataFrame(to_insert)
            insert_df["date"] = insert_df["date"].apply(_to_date_str)
            insert_df.to_sql(
                "fact_economic_observations",
                conn,
                schema="raw",
                if_exists="append",
                index=False,
            )

        for row in to_update:
            conn.execute(
                text("""
                    UPDATE raw.fact_economic_observations
                    SET value = :value, series_name = :series_name, source = :source
                    WHERE series_id = :series_id AND date = :date
                """),
                {
                    "series_id": row["series_id"],
                    "date": _to_date_str(row["date"]),
                    "value": None if pd.isna(row["value"]) else float(row["value"]),
                    "series_name": row["series_name"],
                    "source": row["source"],
                },
            )

    return stats


def upsert_dim_series(df: pd.DataFrame, bind: Engine | Connection) -> dict:
    """
    Upsert a dimension DataFrame into raw.dim_series.

    Primary key: series_id. New series are inserted. An existing row keeps
    its name and source; only its ``frequency`` is set when the frame
    carries one that differs (a row loaded before the column existed has
    none).

    ``bind`` is an Engine or a Connection, as for ``upsert_observations``.

    Returns
    -------
    dict with keys: inserted, updated, unchanged
    """
    stats = {"inserted": 0, "updated": 0, "unchanged": 0}

    # Same full-table-read shape as upsert_observations, but a lighter one:
    # the dim table is bounded by the number of distinct series (low
    # thousands at most), not by observation volume, so this read does not
    # grow the way the fact-table read does. See
    # economic-data-api/docs/scale_and_performance.md.
    with transaction(bind) as conn:
        existing = pd.read_sql("SELECT series_id, frequency FROM raw.dim_series", conn)

        stored = dict(zip(existing["series_id"], existing["frequency"]))

        new_rows = df[~df["series_id"].isin(stored.keys())]
        if not new_rows.empty:
            new_rows.to_sql(
                "dim_series",
                conn,
                schema="raw",
                if_exists="append",
                index=False,
            )
            stats["inserted"] = len(new_rows)

        changed = []
        if "frequency" in df.columns:
            known = df[df["series_id"].isin(stored.keys())]
            for series_id, frequency in zip(known["series_id"], known["frequency"]):
                if isinstance(frequency, str) and frequency != stored[series_id]:
                    changed.append({"series_id": series_id, "frequency": frequency})
        if changed:
            conn.execute(
                text("UPDATE raw.dim_series SET frequency = :frequency "
                     "WHERE series_id = :series_id"),
                changed,
            )
    stats["updated"] = len(changed)
    stats["unchanged"] = len(df) - stats["inserted"] - stats["updated"]

    return stats
