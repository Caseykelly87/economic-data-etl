"""Database connection settings shared by every entry point.

Every command reads one environment variable, ``DATABASE_URL``. Hosting
providers hand out Postgres URLs as ``postgres://`` or ``postgresql://``;
the pinned SQLAlchemy reads a bare ``postgresql://`` as psycopg 3, which
is not installed, so each Postgres spelling is rewritten to the psycopg2
driver here. Query parameters such as ``sslmode`` are kept as given.
SQLite URLs pass through for the macro pipeline's local default.
"""

from __future__ import annotations

import os

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

DATABASE_URL_ENV = "DATABASE_URL"

_POSTGRES_PREFIXES = ("postgresql+psycopg2://", "postgresql://", "postgres://")
_NORMALISED_PREFIX = "postgresql+psycopg2://"


class DatabaseUrlError(ValueError):
    """The URL is not one this project can connect with.

    The message names the scheme only, never the rest of the URL, so a
    credential cannot reach a log through it.
    """


def normalise_database_url(url: str) -> str:
    """Return ``url`` with any accepted Postgres scheme on psycopg2."""
    cleaned = url.strip()
    for prefix in _POSTGRES_PREFIXES:
        if cleaned.startswith(prefix):
            return _NORMALISED_PREFIX + cleaned[len(prefix):]
    if cleaned.startswith("sqlite:"):
        return cleaned
    scheme = cleaned.split("://", 1)[0] if "://" in cleaned else "(none)"
    raise DatabaseUrlError(
        f"unsupported database URL scheme {scheme!r}: use postgresql://, "
        "postgres:// or postgresql+psycopg2://"
    )


def database_url_from_env(default: str | None = None) -> str:
    """Read ``DATABASE_URL`` (or ``default`` when unset) and normalise it.

    Raises :class:`DatabaseUrlError` when neither is available.
    """
    raw = os.environ.get(DATABASE_URL_ENV) or default
    if not raw:
        raise DatabaseUrlError(f"{DATABASE_URL_ENV} is not set")
    return normalise_database_url(raw)


def create_db_engine(url: str) -> Engine:
    """``create_engine`` on the normalised URL."""
    return create_engine(normalise_database_url(url))
