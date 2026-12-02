"""Grocery landing tables and the pipeline run log.

``grocery`` holds what the load writes: one row per store-day, per
store-day-department and per flag, exactly as the batch transform emits
them, plus the store dimension and the promotion schedule detection
reads. The daily tables have no natural-key uniqueness, because the sim
injects exact duplicate department rows on purpose; a re-load replaces a
date's rows instead. ``load_id`` is the ``ops.pipeline_runs.run_id`` that
wrote the row, and ``line_no`` is the row's 0-based position within its
date, so ``ORDER BY date, line_no`` gives the batch output order.

Money and rates are double precision so values round-trip exactly
against the parquet files.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-02
"""

from __future__ import annotations

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | None = None
depends_on: str | None = None

DAILY_TABLES = ("store_daily_metrics", "department_daily_metrics", "anomaly_flags")


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS ops")
    op.execute("CREATE SCHEMA IF NOT EXISTS grocery")
    op.execute("""
        CREATE TABLE ops.pipeline_runs (
            run_id             BIGSERIAL PRIMARY KEY,
            started_at         TIMESTAMPTZ NOT NULL,
            finished_at        TIMESTAMPTZ,
            status             TEXT NOT NULL
                CONSTRAINT pipeline_runs_status_check
                CHECK (status IN ('running', 'succeeded', 'failed')),
            business_date_from DATE,
            business_date_to   DATE,
            rows_store         INTEGER,
            rows_department    INTEGER,
            rows_flags         INTEGER,
            macro_status       TEXT
                CONSTRAINT pipeline_runs_macro_status_check
                CHECK (macro_status IN ('succeeded', 'failed', 'skipped')),
            detail             TEXT
        )
    """)
    op.execute("""
        CREATE TABLE grocery.store_daily_metrics (
            date              DATE NOT NULL,
            store_id          INTEGER NOT NULL,
            total_sales       DOUBLE PRECISION NOT NULL,
            transaction_count INTEGER NOT NULL,
            avg_basket_size   DOUBLE PRECISION,
            labor_cost_pct    DOUBLE PRECISION,
            load_id           BIGINT NOT NULL REFERENCES ops.pipeline_runs (run_id),
            line_no           INTEGER NOT NULL
        )
    """)
    op.execute("""
        CREATE TABLE grocery.department_daily_metrics (
            date             DATE NOT NULL,
            store_id         INTEGER NOT NULL,
            department_id    INTEGER NOT NULL,
            net_sales        DOUBLE PRECISION NOT NULL,
            transactions     INTEGER NOT NULL,
            units_sold       INTEGER NOT NULL,
            gross_margin_pct DOUBLE PRECISION NOT NULL,
            load_id          BIGINT NOT NULL REFERENCES ops.pipeline_runs (run_id),
            line_no          INTEGER NOT NULL
        )
    """)
    op.execute("""
        CREATE TABLE grocery.anomaly_flags (
            date               DATE NOT NULL,
            store_id           INTEGER NOT NULL,
            rule_id            TEXT NOT NULL,
            actual_value       DOUBLE PRECISION NOT NULL,
            expected_low       DOUBLE PRECISION NOT NULL,
            expected_high      DOUBLE PRECISION NOT NULL,
            distance_from_band DOUBLE PRECISION NOT NULL,
            severity_score     DOUBLE PRECISION NOT NULL,
            severity_level     TEXT NOT NULL,
            load_id            BIGINT NOT NULL REFERENCES ops.pipeline_runs (run_id),
            line_no            INTEGER NOT NULL
        )
    """)
    for table in DAILY_TABLES:
        op.execute(f"CREATE INDEX {table}_date_idx ON grocery.{table} (date)")
        op.execute(
            f"CREATE INDEX {table}_store_date_idx ON grocery.{table} (store_id, date)"
        )
    op.execute("""
        CREATE TABLE grocery.dim_stores (
            store_id           INTEGER PRIMARY KEY,
            store_name         TEXT,
            address            TEXT,
            city               TEXT,
            zip                TEXT CHECK (char_length(zip) = 5),
            county_fips        TEXT CHECK (char_length(county_fips) = 5),
            trade_area_profile TEXT,
            sqft               INTEGER,
            open_date          DATE,
            base_daily_revenue DOUBLE PRECISION
        )
    """)
    op.execute("""
        CREATE TABLE grocery.promotions (
            department_id INTEGER NOT NULL,
            start_date    DATE NOT NULL,
            end_date      DATE NOT NULL,
            load_id       BIGINT NOT NULL REFERENCES ops.pipeline_runs (run_id),
            CHECK (end_date >= start_date)
        )
    """)


def downgrade() -> None:
    op.execute("DROP SCHEMA IF EXISTS grocery CASCADE")
    op.execute("DROP SCHEMA IF EXISTS ops CASCADE")
