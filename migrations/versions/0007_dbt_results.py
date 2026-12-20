"""Record each dbt build and its test results.

``ops.dbt_builds`` holds one row per recorded ``dbt build`` of the
warehouse: dbt's invocation id (unique, so a build is recorded once),
the newest landing load when the build started, its start and finish,
whether it succeeded, and its test and model counts by status.
``ops.dbt_test_results`` holds one row per test of that build: the test,
the model a generic test is attached to, its status, the failing rows
dbt counted and how long it ran. dbt's message text is not kept: for an
errored test it can carry SQL and database text.

``python -m src.dbt_results record`` writes both from dbt's
``run_results.json`` after a build. The checks hold every text column
the API shows to plain tokens, so it can show them without escaping.

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-19
"""

from __future__ import annotations

from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.dbt_builds (
            build_id BIGSERIAL PRIMARY KEY,
            invocation_id UUID NOT NULL CONSTRAINT dbt_builds_invocation_id_key UNIQUE,
            load_id BIGINT REFERENCES ops.pipeline_runs (run_id),
            started_at TIMESTAMPTZ NOT NULL,
            finished_at TIMESTAMPTZ NOT NULL,
            status TEXT NOT NULL
                CONSTRAINT dbt_builds_status_check CHECK (status IN ('succeeded', 'failed')),
            tests_pass INTEGER NOT NULL,
            tests_warn INTEGER NOT NULL,
            tests_fail INTEGER NOT NULL,
            tests_error INTEGER NOT NULL,
            tests_skipped INTEGER NOT NULL,
            models_ok INTEGER NOT NULL,
            models_error INTEGER NOT NULL,
            models_skipped INTEGER NOT NULL,
            dbt_version TEXT NOT NULL
                CONSTRAINT dbt_builds_dbt_version_check
                CHECK (dbt_version ~ '^[0-9A-Za-z.+-]{1,32}$'),
            recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT dbt_builds_counts_check CHECK (
                least(tests_pass, tests_warn, tests_fail, tests_error, tests_skipped,
                      models_ok, models_error, models_skipped) >= 0
            )
        )
        """
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.dbt_test_results (
            build_id BIGINT NOT NULL REFERENCES ops.dbt_builds (build_id) ON DELETE CASCADE,
            test_id TEXT NOT NULL
                CONSTRAINT dbt_test_results_test_id_check
                CHECK (test_id ~ '^[A-Za-z0-9_.]+$' AND char_length(test_id) <= 512),
            test_name TEXT NOT NULL
                CONSTRAINT dbt_test_results_test_name_check
                CHECK (test_name ~ '^[A-Za-z0-9_]+$' AND char_length(test_name) <= 512),
            model TEXT
                CONSTRAINT dbt_test_results_model_check
                CHECK (model ~ '^[A-Za-z0-9_]+$' AND char_length(model) <= 256),
            status TEXT NOT NULL
                CONSTRAINT dbt_test_results_status_check
                CHECK (status IN ('pass', 'warn', 'fail', 'error', 'skipped')),
            failures INTEGER CONSTRAINT dbt_test_results_failures_check CHECK (failures >= 0),
            seconds DOUBLE PRECISION NOT NULL
                CONSTRAINT dbt_test_results_seconds_check CHECK (seconds >= 0),
            PRIMARY KEY (build_id, test_id)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ops.dbt_test_results")
    op.execute("DROP TABLE IF EXISTS ops.dbt_builds")
