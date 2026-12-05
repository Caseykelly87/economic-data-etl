"""Record what started each pipeline run.

``ops.pipeline_runs.trigger`` names the source of a run, as the daily
job sends it: ``cloud-scheduler`` (the Cloud Scheduler dispatch),
``github-schedule`` (the GitHub cron), ``manual`` (started by hand) or
``compose-rehearsal`` (the local stack rehearsal), so the run history
shows which trigger fired. It is nullable: rows written before this
revision, and commands run without a trigger, leave it empty. The check
holds it to the token the load commands accept, so the API can show it
without escaping.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-04
"""

from __future__ import annotations

from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE ops.pipeline_runs ADD COLUMN IF NOT EXISTS trigger TEXT "
        "CONSTRAINT pipeline_runs_trigger_check CHECK (trigger ~ '^[a-z0-9_-]{1,32}$')"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE ops.pipeline_runs DROP COLUMN IF EXISTS trigger")
