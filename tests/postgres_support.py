"""Shared guard, reset and clean-up for the tests that need a real PostgreSQL.

They run only when ``TEST_DATABASE_URL`` names a throwaway database
(name ending in ``_test`` or starting with ``test_``), because they drop
and recreate every schema this project owns. Without the variable they
are skipped, so a plain ``pytest`` needs no database.

Under ``pytest -n`` (pytest-xdist) each worker uses its own database,
named after the one in ``TEST_DATABASE_URL`` (``etl_test`` becomes
``etl_gw0_test``) and created on first use, so workers never drop each
other's schemas. The role in the URL needs ``CREATEDB`` for that; a
serial run needs nothing new.
"""

from __future__ import annotations

import os
from functools import cache

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.engine import Engine

from src.db import normalise_database_url
from src.migrate import ALEMBIC_INI, upgrade_database

ENV_VAR = "TEST_DATABASE_URL"

# Every schema the migrations, the macro code and dbt create.
OWNED_SCHEMAS: tuple[str, ...] = (
    "raw", "staging", "public_analytics", "grocery", "ops", "grocery_staging", "marts",
    "triage",
)


def is_test_database_name(database: str) -> bool:
    """True for names that mark a throwaway database: ``etl_test``,
    ``economic_test``, ``test_etl``. A name that merely contains "test"
    (``latest_prod``) does not qualify."""
    return database.endswith("_test") or database.startswith("test_")


def worker_database_name(database: str, worker: str | None) -> str:
    """The database a parallel worker uses: the worker id goes inside the
    throwaway marker (``etl_test`` -> ``etl_gw0_test``, ``test_etl`` ->
    ``test_gw0_etl``). ``None`` (a serial run) keeps the name."""
    if not worker:
        return database
    if database.endswith("_test"):
        return f"{database[:-len('_test')]}_{worker}_test"
    return f"test_{worker}_{database[len('test_'):]}"


def url_or_skip() -> str:
    """The normalised test database URL, or a skip when it is not set.
    Under pytest-xdist, the URL of this worker's own database."""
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
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    if worker:
        return _worker_database(url, worker_database_name(database, worker))
    return url


@cache
def _worker_database(url: str, name: str) -> str:
    """Create ``name`` next to the configured database if it is missing,
    once per process, and return its URL."""
    admin = create_engine(url, isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": name},
            ).first()
            if exists is None:
                quoted = conn.dialect.identifier_preparer.quote(name)
                conn.execute(text(f"CREATE DATABASE {quoted}"))
    finally:
        admin.dispose()
    return make_url(url).set(database=name).render_as_string(hide_password=False)


def reset_database(engine: Engine) -> None:
    """Drop every owned schema and the migration version table."""
    with engine.begin() as conn:
        for schema in OWNED_SCHEMAS:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        conn.execute(text("DROP TABLE IF EXISTS public.alembic_version"))


@cache
def _head_revision() -> str | None:
    return ScriptDirectory.from_config(Config(str(ALEMBIC_INI))).get_current_head()


def clean_database(engine: Engine) -> None:
    """Leave the database migrated to head with every owned table empty.

    When it already is at head, the tables are truncated (identities
    restarted, so run ids start at 1 again), which is several times
    quicker than dropping the schemas and migrating again; otherwise it
    is reset and migrated. Truncation leaves the schema alone, so a test
    that changes the schema itself must use :func:`reset_database`.
    """
    with engine.begin() as conn:
        at_head = conn.execute(text(
            "SELECT to_regclass('public.alembic_version') IS NOT NULL"
        )).scalar_one() and conn.execute(
            text("SELECT version_num FROM public.alembic_version")
        ).scalar() == _head_revision()
        if at_head:
            tables = conn.execute(text(
                "SELECT quote_ident(table_schema) || '.' || quote_ident(table_name) "
                "FROM information_schema.tables "
                "WHERE table_type = 'BASE TABLE' AND table_schema = ANY(:schemas) "
                "ORDER BY 1"
            ), {"schemas": list(OWNED_SCHEMAS)}).scalars().all()
            if tables:
                conn.execute(text(f"TRUNCATE {', '.join(tables)} RESTART IDENTITY CASCADE"))
            return
    reset_database(engine)
    upgrade_database(engine.url.render_as_string(hide_password=False))
