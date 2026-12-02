"""Alembic environment: online migrations against DATABASE_URL.

``src.migrate`` passes a URL through ``config.attributes`` so tests and
the CLI can migrate a given database; otherwise ``DATABASE_URL`` is read
and normalised the same way every other entry point reads it.
"""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool

from src.db import database_url_from_env, normalise_database_url

config = context.config

if config.config_file_name is not None and config.attributes.get("configure_logger", True):
    fileConfig(config.config_file_name)


def run_migrations_online() -> None:
    given = config.attributes.get("database_url")
    url = normalise_database_url(given) if given else database_url_from_env()
    if not url.startswith("postgresql"):
        raise RuntimeError("migrations run against PostgreSQL only")
    engine = create_engine(url, poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, transaction_per_migration=True)
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()


if context.is_offline_mode():
    raise RuntimeError("offline (SQL script) mode is not supported; run against a database")
run_migrations_online()
