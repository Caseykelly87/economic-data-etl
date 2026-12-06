"""Stores of a chain that grows, and the chain each run loaded.

The simulator now reads its stores from a chain file. A store's location
is a street name (no house number) and a subdivision or neighbourhood;
a chain may close a store (``close_date``, the first day without rows)
and groups its stores into regions. ``address`` held a street with a
house number, so it becomes ``street`` and is cleared; the next load
writes every store's street. City, ZIP and county stay nullable: a chain
without a places file has none.

``ops.pipeline_runs.chain_id`` is the chain the run's input was
generated for (the sim's ``manifest.json``), so the run history says
which chain the database holds and a load of another chain can be
refused. It is nullable: runs before this revision, and inputs without
a chain, leave it empty.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-06
"""

from __future__ import annotations

from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("ALTER TABLE grocery.dim_stores RENAME COLUMN address TO street")
    op.execute("UPDATE grocery.dim_stores SET street = NULL")
    op.execute("ALTER TABLE grocery.dim_stores ADD COLUMN subdivision TEXT")
    op.execute(
        "ALTER TABLE grocery.dim_stores ADD COLUMN close_date DATE "
        "CONSTRAINT dim_stores_close_after_open CHECK (close_date > open_date)"
    )
    op.execute("ALTER TABLE grocery.dim_stores ADD COLUMN region TEXT")
    op.execute(
        "ALTER TABLE ops.pipeline_runs ADD COLUMN chain_id TEXT "
        "CONSTRAINT pipeline_runs_chain_id_check CHECK (chain_id ~ '^[a-z0-9][a-z0-9-]{0,63}$')"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE ops.pipeline_runs DROP COLUMN IF EXISTS chain_id")
    op.execute("ALTER TABLE grocery.dim_stores DROP COLUMN IF EXISTS region")
    op.execute("ALTER TABLE grocery.dim_stores DROP COLUMN IF EXISTS close_date")
    op.execute("ALTER TABLE grocery.dim_stores DROP COLUMN IF EXISTS subdivision")
    op.execute("ALTER TABLE grocery.dim_stores RENAME COLUMN street TO address")
