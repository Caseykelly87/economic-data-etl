"""Integration tests for the macro load path on a real PostgreSQL.

The rest of the suite runs the warehouse SQL on in-memory SQLite. These
tests cover what only Postgres exercises: ``CREATE SCHEMA``, the
``CAST(date AS DATE)`` in staging, NULL round-trips through psycopg2, and
re-running the load and mart build against data that is already there.

They need a throwaway database named in ``TEST_DATABASE_URL``, for
example ``postgresql://postgres:postgres@localhost:5432/etl_test`` (any
spelling ``src.db.normalise_database_url`` accepts). Each
test drops and recreates the ``raw``, ``staging`` and ``public_analytics``
schemas, so the database name must end in ``_test`` or start with
``test_``. Without the variable
every test here is skipped and the default ``pytest`` run stays local.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest
from sqlalchemy import text

from src import load, marts
from src.db import create_db_engine
from src.load import WAREHOUSE_SCHEMAS
from tests.postgres_support import is_test_database_name, url_or_skip

pytestmark = pytest.mark.postgres


@pytest.mark.parametrize(
    "database", ["etl_test", "economic_test", "test_etl", "test_economic_data"],
)
def test_guard_accepts_throwaway_database_names(database):
    assert is_test_database_name(database)


@pytest.mark.parametrize(
    "database", ["latest_prod", "contest", "testing", "prod_like", "test", "", "etl_tests"],
)
def test_guard_rejects_names_that_only_contain_test(database):
    assert not is_test_database_name(database)


def _drop_schemas(engine) -> None:
    with engine.begin() as conn:
        for schema in WAREHOUSE_SCHEMAS:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))


@pytest.fixture
def pg_engine():
    engine = create_db_engine(url_or_skip())
    _drop_schemas(engine)
    yield engine
    _drop_schemas(engine)
    engine.dispose()


def _observations(rows: list[tuple[str, str, str, float | None, str]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "series_id": [r[0] for r in rows],
            "series_name": [r[1] for r in rows],
            "date": pd.to_datetime([r[2] for r in rows]),
            "value": [float("nan") if r[3] is None else r[3] for r in rows],
            "source": [r[4] for r in rows],
        }
    )


def _fact_rows(engine) -> list[tuple]:
    with engine.connect() as conn:
        return conn.execute(text(
            "SELECT series_id, date, value FROM raw.fact_economic_observations "
            "ORDER BY series_id, date"
        )).fetchall()


_FIRST_LOAD = [
    ("UNRATE", "UNRATE", "2024-01-01", 3.7, "FRED"),
    ("UNRATE", "UNRATE", "2024-02-01", None, "FRED"),   # FRED "." becomes NaN
    ("CPIAUCSL", "CPI_ALL", "2024-01-01", 300.0, "FRED"),
    ("CUUR0000SA0", "CPI_URBAN", "2024-01-01", 308.0, "BLS"),
    ("GDPC1", "GDP_REAL", "2023-10-01", 22000.0, "FRED"),
    ("FEDFUNDS", "MONEY_COST", "2024-01-01", 5.33, "FRED"),
]


class TestSchemasAndTables:
    def test_creates_the_three_schemas_and_raw_tables(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        with pg_engine.connect() as conn:
            schemas = {r[0] for r in conn.execute(text(
                "SELECT schema_name FROM information_schema.schemata"
            ))}
            tables = {tuple(r) for r in conn.execute(text(
                "SELECT table_schema, table_name FROM information_schema.tables "
                "WHERE table_schema = 'raw'"
            ))}
        assert set(WAREHOUSE_SCHEMAS) <= schemas
        assert tables == {("raw", "fact_economic_observations"), ("raw", "dim_series")}

    def test_second_call_keeps_loaded_rows(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        load.upsert_observations(_observations(_FIRST_LOAD), pg_engine)
        load.ensure_tables_exist(pg_engine)
        assert len(_fact_rows(pg_engine)) == len(_FIRST_LOAD)


class TestUpsertObservations:
    def test_nan_is_stored_as_null(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        load.upsert_observations(_observations(_FIRST_LOAD), pg_engine)
        with pg_engine.connect() as conn:
            value = conn.execute(text(
                "SELECT value FROM raw.fact_economic_observations "
                "WHERE series_id = 'UNRATE' AND date = '2024-02-01'"
            )).scalar_one()
        assert value is None

    def test_rerun_with_the_same_rows_changes_nothing(self, pg_engine):
        """A NULL read back from Postgres must compare equal to the incoming
        NaN, or every re-run would rewrite the missing observations."""
        load.ensure_tables_exist(pg_engine)
        first = load.upsert_observations(_observations(_FIRST_LOAD), pg_engine)
        before = _fact_rows(pg_engine)
        second = load.upsert_observations(_observations(_FIRST_LOAD), pg_engine)
        assert first == {"inserted": 6, "updated": 0, "unchanged": 0}
        assert second == {"inserted": 0, "updated": 0, "unchanged": 6}
        assert _fact_rows(pg_engine) == before

    def test_revisions_update_in_place(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        load.upsert_observations(_observations(_FIRST_LOAD), pg_engine)
        revised = _observations([
            ("UNRATE", "UNRATE", "2024-01-01", 3.8, "FRED"),     # revised value
            ("UNRATE", "UNRATE", "2024-02-01", 3.9, "FRED"),     # NULL filled in
            ("FEDFUNDS", "MONEY_COST", "2024-01-01", None, "FRED"),  # value withdrawn
            ("UNRATE", "UNRATE", "2024-03-01", 3.9, "FRED"),     # new month
        ])
        stats = load.upsert_observations(revised, pg_engine)
        assert stats == {"inserted": 1, "updated": 3, "unchanged": 0}
        rows = {(r[0], r[1]): r[2] for r in _fact_rows(pg_engine)}
        assert len(rows) == len(_FIRST_LOAD) + 1
        assert rows[("UNRATE", "2024-01-01")] == 3.8
        assert rows[("UNRATE", "2024-02-01")] == 3.9
        assert rows[("FEDFUNDS", "2024-01-01")] is None
        assert rows[("CPIAUCSL", "2024-01-01")] == 300.0

    def test_watermark_is_the_latest_loaded_date_per_series(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        assert load.latest_observation_dates(pg_engine, "FRED") == {}
        load.upsert_observations(_observations(_FIRST_LOAD), pg_engine)
        assert load.latest_observation_dates(pg_engine, "FRED") == {
            "UNRATE": "2024-02-01",
            "CPIAUCSL": "2024-01-01",
            "GDPC1": "2023-10-01",
            "FEDFUNDS": "2024-01-01",
        }
        assert load.latest_observation_dates(pg_engine, "BLS") == {
            "CUUR0000SA0": "2024-01-01",
        }


class TestUpsertDimSeries:
    def test_inserts_new_series_and_never_overwrites(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        first = pd.DataFrame({
            "series_id": ["UNRATE", "FEDFUNDS"],
            "series_name": ["UNRATE", "MONEY_COST"],
            "source": ["FRED", "FRED"],
        })
        second = pd.DataFrame({
            "series_id": ["UNRATE", "GDPC1"],
            "series_name": ["RENAMED", "GDP_REAL"],
            "source": ["FRED", "FRED"],
        })
        assert load.upsert_dim_series(first, pg_engine) == {
            "inserted": 2, "updated": 0, "unchanged": 0,
        }
        assert load.upsert_dim_series(second, pg_engine) == {
            "inserted": 1, "updated": 0, "unchanged": 1,
        }
        with pg_engine.connect() as conn:
            rows = dict(conn.execute(text(
                "SELECT series_id, series_name FROM raw.dim_series"
            )).fetchall())
        assert rows == {"UNRATE": "UNRATE", "FEDFUNDS": "MONEY_COST", "GDPC1": "GDP_REAL"}


class TestBuildMarts:
    @staticmethod
    def _loaded(engine) -> None:
        load.ensure_tables_exist(engine)
        load.upsert_observations(_observations(_FIRST_LOAD), engine)

    @staticmethod
    def _snapshot(engine) -> dict[str, list[tuple]]:
        tables = [
            "staging.stg_economic_observations",
            "public_analytics.mart_inflation",
            "public_analytics.mart_labor_market",
            "public_analytics.mart_gdp",
            "public_analytics.mart_economic_summary",
        ]
        with engine.connect() as conn:
            return {
                t: conn.execute(text(f"SELECT * FROM {t} ORDER BY 1, 2")).fetchall()
                for t in tables
            }

    def test_staging_casts_text_dates_to_real_dates(self, pg_engine):
        self._loaded(pg_engine)
        marts.build_marts(pg_engine)
        with pg_engine.connect() as conn:
            data_type = conn.execute(text(
                "SELECT data_type FROM information_schema.columns "
                "WHERE table_schema = 'staging' AND table_name = 'stg_economic_observations' "
                "AND column_name = 'observation_date'"
            )).scalar_one()
            gdp_date = conn.execute(text(
                "SELECT observation_date FROM staging.stg_economic_observations "
                "WHERE series_id = 'GDPC1'"
            )).scalar_one()
        assert data_type == "date"
        assert gdp_date == date(2023, 10, 1)

    def test_marts_route_series_and_keep_the_null_out_of_the_summary(self, pg_engine):
        self._loaded(pg_engine)
        stats = marts.build_marts(pg_engine)
        assert stats == {
            "staging": 6,
            "mart_inflation": 2,
            "mart_labor_market": 2,
            "mart_gdp": 1,
            "mart_economic_summary": 5,
        }
        snap = self._snapshot(pg_engine)
        assert {r[0] for r in snap["public_analytics.mart_inflation"]} == {
            "CPIAUCSL", "CUUR0000SA0",
        }
        summary = {r[0]: r for r in snap["public_analytics.mart_economic_summary"]}
        # The newest UNRATE observation has no value, so the summary gives
        # the newest one that has: January.
        assert summary["UNRATE"][3] == date(2024, 1, 1)
        assert summary["UNRATE"][4] == 3.7
        assert "FEDFUNDS" in summary

    def test_rebuild_is_idempotent(self, pg_engine):
        self._loaded(pg_engine)
        marts.build_marts(pg_engine)
        first = self._snapshot(pg_engine)
        marts.build_marts(pg_engine)
        assert self._snapshot(pg_engine) == first

    def test_rebuild_after_a_revision_reflects_it_without_duplicates(self, pg_engine):
        self._loaded(pg_engine)
        marts.build_marts(pg_engine)
        load.upsert_observations(
            _observations([("UNRATE", "UNRATE", "2024-02-01", 3.9, "FRED")]), pg_engine,
        )
        marts.build_marts(pg_engine)
        snap = self._snapshot(pg_engine)
        labor = [r for r in snap["public_analytics.mart_labor_market"] if r[0] == "UNRATE"]
        assert len(labor) == 2
        summary = {r[0]: r for r in snap["public_analytics.mart_economic_summary"]}
        assert summary["UNRATE"][4] == 3.9


class TestOneTransaction:
    """``upsert_observations``, ``upsert_dim_series`` and ``build_marts``
    take a connection and leave the commit to its caller, so the pipeline
    can run all three in one transaction."""

    def test_nothing_is_kept_when_the_transaction_fails(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        dims = pd.DataFrame({
            "series_id": ["UNRATE"], "series_name": ["UNRATE"],
            "source": ["FRED"], "frequency": ["monthly"],
        })
        with pytest.raises(RuntimeError, match="after the marts"):
            with pg_engine.begin() as conn:
                load.upsert_observations(_observations(_FIRST_LOAD), conn)
                load.upsert_dim_series(dims, conn)
                marts.build_marts(conn)
                raise RuntimeError("after the marts")

        assert _fact_rows(pg_engine) == []
        with pg_engine.connect() as conn:
            dim_rows = conn.execute(text("SELECT COUNT(*) FROM raw.dim_series")).scalar_one()
            staging = conn.execute(text(
                "SELECT to_regclass('staging.stg_economic_observations')"
            )).scalar_one()
        assert dim_rows == 0
        assert staging is None

    def test_a_committed_transaction_keeps_every_step(self, pg_engine):
        load.ensure_tables_exist(pg_engine)
        with pg_engine.begin() as conn:
            stats = load.upsert_observations(_observations(_FIRST_LOAD), conn)
            build = marts.build_marts(conn)
        assert stats["inserted"] == 6
        assert build["staging"] == 6
        assert len(_fact_rows(pg_engine)) == 6
