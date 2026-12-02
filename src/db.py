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
from sqlalchemy.exc import SQLAlchemyError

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


def sqlstate(exc: BaseException) -> str | None:
    """The Postgres SQLSTATE behind a database error, when there is one."""
    return getattr(getattr(exc, "orig", None), "pgcode", None)


def error_text(exc: BaseException, limit: int = 500) -> str:
    """Text about an error that is safe to log and to store.

    A database error's own text names the server host and the role and
    can carry the statement and its parameters, so it is reduced to the
    error class, the driver's class and the SQLSTATE. Any other error is
    ``Class: message``, cut to ``limit`` characters.
    """
    if isinstance(exc, SQLAlchemyError):
        orig = getattr(exc, "orig", None)
        if orig is None:
            return type(exc).__name__
        code = sqlstate(exc)
        inner = type(orig).__name__ + (f", SQLSTATE {code}" if code else "")
        return f"{type(exc).__name__} ({inner})"
    text = f"{type(exc).__name__}: {exc}"
    return text if len(text) <= limit else text[: limit - 3] + "..."
