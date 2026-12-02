"""Run dbt against the database named in DATABASE_URL.

dbt-postgres wants host, port, user, password and database as separate
profile fields. This reads DATABASE_URL (postgresql://, postgres:// or
postgresql+psycopg2://, the spellings the pipeline accepts), puts the
parts in the KS_PG_* variables profiles.yml reads, and runs dbt with the
remaining arguments and this folder as the profiles directory. Standard
library only, so it runs in the warehouse environment.

    cd warehouse
    DATABASE_URL=postgresql://user:pass@host:5432/db?sslmode=require python run_dbt.py build

KS_READ_ROLE, when set, names a role that is granted select on every mart
table and usage on the marts schema after each build (dbt recreates the
tables, which drops earlier grants).
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

HERE = Path(__file__).resolve().parent
SCHEMES = ("postgresql", "postgres", "postgresql+psycopg2")
READ_ROLE_ENV = "KS_READ_ROLE"
_PLAIN_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")


def check_read_role(role: str) -> None:
    """Refuse a read role name that is not a plain lower-case identifier.

    dbt_project.yml puts the name into GRANT statements as it is, so a
    name that would need quoting is stopped here instead.
    """
    if not _PLAIN_IDENTIFIER.fullmatch(role):
        raise SystemExit(f"run_dbt: {READ_ROLE_ENV} must be a lower-case identifier")


def profile_env(database_url: str) -> dict[str, str]:
    """The KS_PG_* variables for ``database_url``. The password is never printed."""
    parts = urlsplit(database_url.strip())
    if parts.scheme not in SCHEMES:
        raise SystemExit(f"run_dbt: unsupported DATABASE_URL scheme {parts.scheme!r}")
    if not parts.hostname or not parts.path.strip("/"):
        raise SystemExit("run_dbt: DATABASE_URL needs a host and a database name")
    env = {
        "KS_PG_HOST": parts.hostname,
        "KS_PG_PORT": str(parts.port or 5432),
        "KS_PG_USER": unquote(parts.username or ""),
        "KS_PG_PASSWORD": unquote(parts.password or ""),
        "KS_PG_DBNAME": unquote(parts.path.lstrip("/")),
    }
    sslmode = parse_qs(parts.query).get("sslmode")
    if sslmode:
        env["KS_PG_SSLMODE"] = sslmode[0]
    return env


def main(argv: list[str]) -> int:
    url = os.environ.get("DATABASE_URL")
    if not url:
        print("run_dbt: DATABASE_URL is not set", file=sys.stderr)
        return 2
    role = os.environ.get(READ_ROLE_ENV)
    if role:
        check_read_role(role)
    dbt = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
    if dbt is None:
        print("run_dbt: dbt is not installed in this environment", file=sys.stderr)
        return 2
    env = {**os.environ, **profile_env(url)}
    command = [dbt, *argv]
    if "--profiles-dir" not in argv:
        command += ["--profiles-dir", str(HERE)]
    return subprocess.run(command, cwd=HERE, env=env, check=False).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
