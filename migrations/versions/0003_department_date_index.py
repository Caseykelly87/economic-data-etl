"""Index department rows on (department_id, date).

The department drilldown reads one department across every date, and
the API's landing-table path for it filters on department_id. Neither
existing index starts with that column, so the read was a scan of the
whole table.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-03
"""

from __future__ import annotations

from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute(
        "CREATE INDEX IF NOT EXISTS department_daily_metrics_department_date_idx "
        "ON grocery.department_daily_metrics (department_id, date)"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS grocery.department_daily_metrics_department_date_idx")
