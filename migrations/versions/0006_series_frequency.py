"""How often each macro series is published.

``raw.dim_series.frequency`` is ``monthly``, ``quarterly`` or
``annual``. Observations are dated at the first day of their period, so
a quarterly series (the Employment Cost Index, real GDP) has one row per
quarter dated 1 January, 1 April, 1 July or 1 October, and the column
says how to read those dates. It is nullable: the next macro run fills
it for every configured series.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-11
"""

from __future__ import annotations

from alembic import op

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE raw.dim_series ADD COLUMN IF NOT EXISTS frequency TEXT "
        "CONSTRAINT dim_series_frequency_check "
        "CHECK (frequency IN ('monthly', 'quarterly', 'annual'))"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE raw.dim_series DROP COLUMN IF EXISTS frequency")
