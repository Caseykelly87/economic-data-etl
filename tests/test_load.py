import pandas as pd
import pytest
from sqlalchemy import inspect, text

from src import load

# ==========================================================
# Table Creation Tests
# Function under test: load.ensure_tables_exist(engine)
# ==========================================================

def test_ensure_tables_creates_observations_table(db_engine):
    load.ensure_tables_exist(db_engine)
    assert inspect(db_engine).has_table("fact_economic_observations", schema="raw")


def test_ensure_tables_creates_dim_table(db_engine):
    load.ensure_tables_exist(db_engine)
    assert inspect(db_engine).has_table("dim_series", schema="raw")


def test_ensure_tables_is_idempotent(db_engine, sample_observations_df):
    """Calling twice must not raise, and the second call must not drop data:
    CREATE IF NOT EXISTS, never CREATE OR REPLACE. Rows written between the
    two calls must survive the repeat invocation."""
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    load.ensure_tables_exist(db_engine)  # repeat call with data already present

    with db_engine.connect() as conn:
        count = conn.execute(
            text("SELECT COUNT(*) FROM raw.fact_economic_observations")
        ).scalar()
    assert count == 3  # the three pre-existing rows survived the repeat call


# ==========================================================
# upsert_observations: initial insert behaviour
# Function under test: load.upsert_observations(df, engine) -> dict
# ==========================================================

def test_upsert_observations_inserts_all_rows(db_engine, sample_observations_df):
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    with db_engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM raw.fact_economic_observations")).scalar()
    assert count == 3


def test_upsert_observations_returns_inserted_count(db_engine, sample_observations_df):
    load.ensure_tables_exist(db_engine)
    result = load.upsert_observations(sample_observations_df, db_engine)
    assert result["inserted"] == 3


def test_upsert_observations_first_run_zero_updated(db_engine, sample_observations_df):
    load.ensure_tables_exist(db_engine)
    result = load.upsert_observations(sample_observations_df, db_engine)
    assert result["updated"] == 0


def test_upsert_observations_correct_value_in_db(db_engine, sample_observations_df):
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    with db_engine.connect() as conn:
        df = pd.read_sql(
            "SELECT * FROM raw.fact_economic_observations WHERE series_id = 'FEDFUNDS'", conn
        )
    assert pytest.approx(df["value"].iloc[0], abs=0.01) == 5.33


def test_upsert_observations_nan_persisted_as_null(db_engine, sample_observations_df):
    """NaN in the DataFrame must become NULL in the database, not the string 'nan'."""
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    with db_engine.connect() as conn:
        df = pd.read_sql(
            "SELECT * FROM raw.fact_economic_observations WHERE series_id = 'UNRATE'", conn
        )

    feb_row = df[df["date"] == pd.Timestamp("2024-02-01")]
    assert feb_row["value"].isna().all()


# ==========================================================
# upsert_observations: upsert / idempotency behaviour
# ==========================================================

def test_upsert_observations_no_duplicates_on_identical_rerun(db_engine, sample_observations_df):
    """Identical second run must not increase the row count."""
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    with db_engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM raw.fact_economic_observations")).scalar()
    assert count == 3


def test_upsert_observations_unchanged_count_on_identical_rerun(db_engine, sample_observations_df):
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)
    result = load.upsert_observations(sample_observations_df, db_engine)
    assert result["unchanged"] == 3
    assert result["inserted"] == 0


def test_upsert_observations_updates_changed_value(db_engine, sample_observations_df):
    """A row with the same (series_id, date) key but a new value must be updated in place."""
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    revised = sample_observations_df.copy()
    revised.loc[revised["series_id"] == "FEDFUNDS", "value"] = 5.50
    load.upsert_observations(revised, db_engine)

    with db_engine.connect() as conn:
        df = pd.read_sql(
            "SELECT * FROM raw.fact_economic_observations WHERE series_id = 'FEDFUNDS'", conn
        )
    assert pytest.approx(df["value"].iloc[0], abs=0.01) == 5.50


def test_upsert_observations_returns_correct_stats_on_partial_update(
    db_engine, sample_observations_df
):
    """1 changed row gives updated=1, unchanged=2, inserted=0."""
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(sample_observations_df, db_engine)

    revised = sample_observations_df.copy()
    revised.loc[revised["series_id"] == "FEDFUNDS", "value"] = 5.50
    result = load.upsert_observations(revised, db_engine)

    assert result["updated"]   == 1
    assert result["unchanged"] == 2
    assert result["inserted"]  == 0


# ==========================================================
# upsert_dim_series Tests
# Function under test: load.upsert_dim_series(df, engine) -> dict
# ==========================================================

def test_upsert_dim_series_inserts_rows(db_engine, sample_dim_df):
    load.ensure_tables_exist(db_engine)
    load.upsert_dim_series(sample_dim_df, db_engine)

    with db_engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM raw.dim_series")).scalar()
    assert count == 3


def test_upsert_dim_series_returns_inserted_count(db_engine, sample_dim_df):
    load.ensure_tables_exist(db_engine)
    result = load.upsert_dim_series(sample_dim_df, db_engine)
    assert result["inserted"] == 3


def test_upsert_dim_series_no_duplicates_on_rerun(db_engine, sample_dim_df):
    load.ensure_tables_exist(db_engine)
    load.upsert_dim_series(sample_dim_df, db_engine)
    load.upsert_dim_series(sample_dim_df, db_engine)

    with db_engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM raw.dim_series")).scalar()
    assert count == 3


def test_upsert_dim_series_unchanged_on_identical_rerun(db_engine, sample_dim_df):
    load.ensure_tables_exist(db_engine)
    load.upsert_dim_series(sample_dim_df, db_engine)
    result = load.upsert_dim_series(sample_dim_df, db_engine)
    assert result["unchanged"] == 3
    assert result["inserted"]  == 0


# ==========================================================
# Incremental watermark
# ==========================================================

def test_latest_observation_dates_empty_store_has_no_watermark(db_engine):
    load.ensure_tables_exist(db_engine)
    assert load.latest_observation_dates(db_engine, "FRED") == {}


def test_latest_observation_dates_per_series_and_source(db_engine, sample_observations_df):
    load.ensure_tables_exist(db_engine)
    bls = pd.DataFrame({
        "series_id": ["CUUR0000SA0"], "series_name": ["CPI_URBAN"],
        "date": pd.to_datetime(["2025-06-01"]), "value": [320.0], "source": ["BLS"],
    })
    load.upsert_observations(pd.concat([sample_observations_df, bls]), db_engine)

    assert load.latest_observation_dates(db_engine, "FRED") == {
        "UNRATE": "2024-02-01",
        "FEDFUNDS": "2024-01-01",
    }


# ==========================================================
# upsert_observations: repeated keys inside one batch
# ==========================================================

def _batch(rows):
    return pd.DataFrame(
        rows, columns=["series_id", "series_name", "date", "value", "source"],
    ).assign(date=lambda d: pd.to_datetime(d["date"]))


def test_upsert_observations_keeps_the_last_of_a_repeated_key(db_engine):
    """A batch can carry the same (series_id, date) more than once, for
    example when two frames for one series are combined. The batch keeps
    the last row for the key instead of inserting both and failing on the
    primary key."""
    load.ensure_tables_exist(db_engine)
    stats = load.upsert_observations(_batch([
        ("UNRATE", "UNRATE", "2024-01-01", 3.7, "FRED"),
        ("UNRATE", "UNRATE", "2024-01-01", 3.8, "FRED"),
        ("UNRATE", "UNRATE", "2024-02-01", 3.9, "FRED"),
    ]), db_engine)

    with db_engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT date, value FROM raw.fact_economic_observations ORDER BY date"
        )).fetchall()
    assert [(str(d)[:10], v) for d, v in rows] == [("2024-01-01", 3.8), ("2024-02-01", 3.9)]
    assert stats == {"inserted": 2, "updated": 0, "unchanged": 0}


def test_upsert_observations_repeated_key_against_an_existing_row_updates_once(db_engine):
    load.ensure_tables_exist(db_engine)
    load.upsert_observations(_batch([("UNRATE", "UNRATE", "2024-01-01", 3.7, "FRED")]), db_engine)

    stats = load.upsert_observations(_batch([
        ("UNRATE", "UNRATE", "2024-01-01", 3.6, "FRED"),
        ("UNRATE", "UNRATE", "2024-01-01", 3.7, "FRED"),
    ]), db_engine)

    assert stats == {"inserted": 0, "updated": 0, "unchanged": 1}


# ==========================================================
# raw.dim_series.frequency
# ==========================================================

def test_a_known_series_gains_its_frequency_without_losing_its_name(db_engine, sample_dim_df):
    """Rows loaded before the column existed have no frequency; the next
    run sets it, and the stored name stays the one first loaded."""
    load.ensure_tables_exist(db_engine)
    load.upsert_dim_series(sample_dim_df, db_engine)
    again = sample_dim_df.assign(
        series_name=["RENAMED", "MONEY_COST", "CPI_URBAN"],
        frequency=["monthly", "monthly", "monthly"],
    )
    assert load.upsert_dim_series(again, db_engine) == {
        "inserted": 0, "updated": 3, "unchanged": 0,
    }
    assert load.upsert_dim_series(again, db_engine) == {
        "inserted": 0, "updated": 0, "unchanged": 3,
    }
    with db_engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT series_id, series_name, frequency FROM raw.dim_series ORDER BY series_id"
        )).fetchall()
    assert [tuple(r) for r in rows] == [
        ("CUUR0000SA0", "CPI_URBAN", "monthly"),
        ("FEDFUNDS", "MONEY_COST", "monthly"),
        ("UNRATE", "UNRATE", "monthly"),
    ]


def test_a_sqlite_file_made_before_the_frequency_column_gets_it(tmp_path):
    from sqlalchemy import create_engine

    url = f"sqlite:///{(tmp_path / 'macro.db').as_posix()}"
    old = create_engine(url)
    load.ensure_schemas(old)
    with old.begin() as conn:
        conn.execute(text(
            "CREATE TABLE raw.dim_series (series_id TEXT PRIMARY KEY, "
            "series_name TEXT NOT NULL, source TEXT NOT NULL)"
        ))
        conn.execute(text("INSERT INTO raw.dim_series VALUES ('UNRATE', 'UNRATE', 'FRED')"))
    old.dispose()

    engine = create_engine(url)
    load.ensure_tables_exist(engine)
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT series_id, frequency FROM raw.dim_series"
        )).fetchall() == [("UNRATE", None)]
    engine.dispose()
