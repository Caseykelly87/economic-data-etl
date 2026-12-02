"""The database URL rule: one env var, three accepted Postgres spellings,
all run on the psycopg2 driver that requirements.txt pins."""

from __future__ import annotations

import pytest

from src.db import DatabaseUrlError, normalise_database_url


@pytest.mark.parametrize(
    "given",
    [
        "postgresql://u:p@host:5432/app",
        "postgres://u:p@host:5432/app",
        "postgresql+psycopg2://u:p@host:5432/app",
    ],
)
def test_postgres_spellings_all_use_psycopg2(given):
    assert normalise_database_url(given) == "postgresql+psycopg2://u:p@host:5432/app"


def test_query_string_is_kept_so_sslmode_comes_from_the_url():
    url = "postgres://u:p@ep-x.neon.tech/app?sslmode=require&channel_binding=require"
    assert normalise_database_url(url) == (
        "postgresql+psycopg2://u:p@ep-x.neon.tech/app"
        "?sslmode=require&channel_binding=require"
    )


def test_sqlite_passes_through_for_the_local_macro_default():
    assert normalise_database_url("sqlite:///data/economic_data.db") == (
        "sqlite:///data/economic_data.db"
    )


def test_surrounding_whitespace_from_a_secret_store_is_ignored():
    assert normalise_database_url("  postgres://u@h/db\n") == "postgresql+psycopg2://u@h/db"


@pytest.mark.parametrize(
    "given", ["postgresql+psycopg://u:secret@h/db", "mysql://u:secret@h/db", "", "not a url"],
)
def test_other_drivers_are_rejected_without_echoing_credentials(given):
    with pytest.raises(DatabaseUrlError) as excinfo:
        normalise_database_url(given)
    assert "secret" not in str(excinfo.value)


def test_url_from_env_normalises_the_variable(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgres://u@h/db")
    from src.db import database_url_from_env

    assert database_url_from_env() == "postgresql+psycopg2://u@h/db"


def test_url_from_env_without_variable_or_default_is_an_error(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    from src.db import database_url_from_env

    with pytest.raises(DatabaseUrlError, match="DATABASE_URL is not set"):
        database_url_from_env()
    assert database_url_from_env("sqlite://") == "sqlite://"


def test_error_text_for_a_database_error_is_its_class_and_sqlstate():
    from sqlalchemy.exc import OperationalError

    from src.db import error_text

    class FakeDriverError(Exception):
        pgcode = "57P01"

    exc = OperationalError(
        "INSERT INTO grocery.anomaly_flags VALUES (...)", {"x": 1},
        FakeDriverError('connection to server at "db.internal" for user "loader" failed'),
    )
    assert error_text(exc) == "OperationalError (FakeDriverError, SQLSTATE 57P01)"


def test_error_text_for_other_errors_is_capped():
    from src.db import error_text

    text_ = error_text(ValueError("x" * 5000), limit=100)
    assert len(text_) <= 100 and text_.startswith("ValueError: x")
