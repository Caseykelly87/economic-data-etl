"""Run the Alembic migrations from Python.

``alembic upgrade head`` from the repository root does the same thing;
these helpers let tests and the load commands migrate a given URL
without changing the working directory.
"""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config

ALEMBIC_INI = Path(__file__).resolve().parent.parent / "alembic.ini"


def _config(database_url: str) -> Config:
    cfg = Config(str(ALEMBIC_INI))
    cfg.attributes["database_url"] = database_url
    cfg.attributes["configure_logger"] = False
    return cfg


def upgrade_database(database_url: str, revision: str = "head") -> None:
    command.upgrade(_config(database_url), revision)


def downgrade_database(database_url: str, revision: str) -> None:
    command.downgrade(_config(database_url), revision)
