"""Unique keys on the grocery landing tables.

A load deletes a date's rows from the three daily tables and copies the
new ones in, under an advisory lock, so a date is never meant to be held
twice. Until now nothing in the database enforced that. This revision
adds unique indexes:

* ``(date, store_id)`` on ``store_daily_metrics``: one row per store-day.
* ``(date, store_id, rule_id)`` on ``anomaly_flags``: one flag per rule
  and store-day, the key triage uses for a flag.
* ``(date, line_no)`` on all three daily tables. ``line_no`` is a row's
  place within its date, so a date written twice repeats it and is
  refused, in the department table as well. It also makes the row order
  the API pages by unique.

Department rows get no natural key. The simulator injects exact
duplicate department rows on purpose and landing keeps rows as they
arrive; staging keeps one copy and tests its key for uniqueness. The
platform's decision record on landing keys gives the reasoning.

Nothing is deleted or repaired here. If a duplicate exists, creating its
index fails and names the key, and the whole upgrade rolls back.
Reloading that date (``backfill``) replaces its rows.

The indexes are built without CONCURRENTLY, which cannot run inside the
migration's transaction; on the landing tables' sizes this takes seconds.

Revision ID: 0009
Revises: 0008
Create Date: 2026-12-31
"""

from __future__ import annotations

from alembic import op

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | None = None
depends_on: str | None = None

STATEMENTS: tuple[str, ...] = (
    "CREATE UNIQUE INDEX store_daily_metrics_date_store_key "
    "ON grocery.store_daily_metrics (date, store_id)",
    "CREATE UNIQUE INDEX anomaly_flags_date_store_rule_key "
    "ON grocery.anomaly_flags (date, store_id, rule_id)",
    "CREATE UNIQUE INDEX store_daily_metrics_date_line_key "
    "ON grocery.store_daily_metrics (date, line_no)",
    "CREATE UNIQUE INDEX department_daily_metrics_date_line_key "
    "ON grocery.department_daily_metrics (date, line_no)",
    "CREATE UNIQUE INDEX anomaly_flags_date_line_key "
    "ON grocery.anomaly_flags (date, line_no)",
)

INDEXES: tuple[str, ...] = (
    "store_daily_metrics_date_store_key",
    "anomaly_flags_date_store_rule_key",
    "store_daily_metrics_date_line_key",
    "department_daily_metrics_date_line_key",
    "anomaly_flags_date_line_key",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    for index in INDEXES:
        op.execute(f"DROP INDEX IF EXISTS grocery.{index}")
