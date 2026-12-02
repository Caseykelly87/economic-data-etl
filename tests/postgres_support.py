"""Shared guard and reset for the tests that need a real PostgreSQL.

They run only when ``TEST_DATABASE_URL`` names a throwaway database
(name ending in ``_test`` or starting with ``test_``), because they drop
and recreate every schema this project owns. Without the variable they
are skipped, so a plain ``pytest`` needs no database.
"""

from __future__ import annotations

import os

import pytest
from sqlalchemy import make_url, text
from sqlalchemy.engine import Engine

from src.db import normalise_database_url

ENV_VAR = "TEST_DATABASE_URL"

# Every schema the migrations, the macro code and dbt create.
OWNED_SCHEMAS: tuple[str, ...] = (
    "raw", "staging", "public_analytics", "grocery", "ops", "grocery_staging", "marts",
)


def is_test_database_name(database: str) -> bool:
    """True for names that mark a throwaway database: ``etl_test``,
    ``economic_test``, ``test_etl``. A name that merely contains "test"
    (``latest_prod``) does not qualify."""
    return database.endswith("_test") or database.startswith("test_")


def url_or_skip() -> str:
    """The normalised test database URL, or a skip when it is not set."""
    raw = os.environ.get(ENV_VAR)
    if not raw:
        pytest.skip(f"{ENV_VAR} is not set; Postgres integration tests need a database")
    url = normalise_database_url(raw)
    database = make_url(url).database or ""
    if not is_test_database_name(database):
        pytest.fail(
            f"{ENV_VAR} points at database {database!r}. These tests drop "
            "schemas, so the database name must end in '_test' or start "
            "with 'test_'."
        )
    return url


def reset_database(engine: Engine) -> None:
    """Drop every owned schema and the migration version table."""
    with engine.begin() as conn:
        for schema in OWNED_SCHEMAS:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        conn.execute(text("DROP TABLE IF EXISTS public.alembic_version"))
