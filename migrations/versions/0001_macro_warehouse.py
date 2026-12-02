"""Macro warehouse: raw, staging and public_analytics.

The macro pipeline (src/load.py, src/marts.py) has always created these
tables itself with CREATE ... IF NOT EXISTS, and still does so on SQLite.
This revision creates the same tables on Postgres, with IF NOT EXISTS so
a database the pipeline has already run against is adopted with its rows.

Revision ID: 0001
Revises:
Create Date: 2026-12-02
"""

from __future__ import annotations

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | None = None
depends_on: str | None = None

DOMAIN_MARTS = ("mart_inflation", "mart_labor_market", "mart_gdp")


def upgrade() -> None:
    for schema in ("raw", "staging", "public_analytics"):
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    op.execute("""
        CREATE TABLE IF NOT EXISTS raw.fact_economic_observations (
            series_id   TEXT NOT NULL,
            series_name TEXT NOT NULL,
            date        TEXT NOT NULL,
            value       DOUBLE PRECISION,
            source      TEXT NOT NULL,
            PRIMARY KEY (series_id, date)
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS raw.dim_series (
            series_id   TEXT PRIMARY KEY,
            series_name TEXT NOT NULL,
            source      TEXT NOT NULL
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS staging.stg_economic_observations (
            series_id        TEXT NOT NULL,
            series_name      TEXT NOT NULL,
            observation_date DATE NOT NULL,
            value            DOUBLE PRECISION,
            source           TEXT NOT NULL,
            PRIMARY KEY (series_id, observation_date)
        )
    """)
    for table in DOMAIN_MARTS:
        op.execute(f"""
            CREATE TABLE IF NOT EXISTS public_analytics.{table} (
                series_id        TEXT NOT NULL,
                observation_date DATE NOT NULL,
                series_name      TEXT NOT NULL,
                value            DOUBLE PRECISION,
                source           TEXT,
                PRIMARY KEY (series_id, observation_date)
            )
        """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS public_analytics.mart_economic_summary (
            series_id    TEXT PRIMARY KEY,
            series_name  TEXT NOT NULL,
            source       TEXT,
            latest_date  DATE,
            latest_value DOUBLE PRECISION
        )
    """)


def downgrade() -> None:
    # Deliberately does nothing. This revision adopts tables the macro
    # pipeline may have created and filled before it existed, and other
    # objects can live in these schemas, so rolling it back must not drop
    # data it does not own. Drop the schemas by hand to remove them.
    pass
