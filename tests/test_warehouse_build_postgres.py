"""dbt builds against a real PostgreSQL: each serving mart records the
landing load it was built from.

The business rule: a reader must be able to tell a serving mart that is
behind the landing tables from one that is current. Every load, a new
business date or a date loaded again, writes store rows under a new run
id, so ``max(load_id)`` of ``grocery.store_daily_metrics`` moves on every
load. Each serving mart stores that value, as it stood when the mart's
inputs were read, in ``source_load_id``; a mart whose value is below the
landing maximum is behind.

dbt runs in its own environment (requirements-warehouse.txt), so these
tests run only when ``KS_DBT_PYTHON`` names that environment's python as
well as ``TEST_DATABASE_URL`` naming a throwaway database.
"""

from __future__ import annotations

import os
import subprocess
from datetime import date
from pathlib import Path

import pytest
from sqlalchemy import text

from src.db import create_db_engine
from src.grocery_cli import backfill, load_canonical_files
from src.migrate import upgrade_database
from tests.canonical_tree import write_tree
from tests.postgres_support import reset_database, url_or_skip

pytestmark = pytest.mark.postgres

WAREHOUSE = Path(__file__).resolve().parent.parent / "warehouse"
DBT_PYTHON_ENV = "KS_DBT_PYTHON"
SERVING_MARTS = ("dashboard_summary", "store_summary", "department_summary", "exception_list")
RELOADED = date(2025, 6, 15)


def _no_macro() -> str:
    raise AssertionError("the macro refresh must not run in these tests")


def dbt_python_or_skip() -> str:
    path = os.environ.get(DBT_PYTHON_ENV)
    if not path:
        pytest.skip(f"{DBT_PYTHON_ENV} is not set; dbt runs in its own environment")
    return path


@pytest.fixture
def engine():
    dbt_python_or_skip()
    url = url_or_skip()
    eng = create_db_engine(url)
    reset_database(eng)
    upgrade_database(url)
    yield eng
    reset_database(eng)
    eng.dispose()


def _build(engine) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if k != "KS_READ_ROLE"}
    env["DATABASE_URL"] = engine.url.render_as_string(hide_password=False)
    return subprocess.run(
        [dbt_python_or_skip(), "run_dbt.py", "build"],
        cwd=WAREHOUSE, env=env, capture_output=True, text=True, check=False,
    )


def _scalar(engine, sql: str):
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar_one()


def _landing_load_id(engine) -> int:
    return int(_scalar(engine, "SELECT max(load_id) FROM grocery.store_daily_metrics"))


def _source_load_ids(engine, mart: str) -> set[int]:
    with engine.connect() as conn:
        rows = conn.execute(text(f"SELECT DISTINCT source_load_id FROM marts.{mart}")).all()
    return {int(r[0]) for r in rows}


def _reload_with_store_one_raised(engine, tmp_path: Path, amount: float) -> None:
    """Load RELOADED again from a sim-shaped tree, store 1's sales raised."""
    root = write_tree(tmp_path / "output", [RELOADED])
    summary = root / "daily" / f"{RELOADED:%Y/%m/%d}" / "store_summary.csv"
    lines = summary.read_text(encoding="utf-8").splitlines()
    for i, line in enumerate(lines[1:], start=1):
        cells = line.split(",")
        if cells[1] == "1":
            cells[2] = repr(float(cells[2]) + amount)
            lines[i] = ",".join(cells)
    summary.write_text("\n".join(lines) + "\n", encoding="utf-8")
    outcome = backfill(engine, root, RELOADED, RELOADED, macro_runner=_no_macro)
    assert outcome.status == "succeeded"


def test_every_serving_mart_records_the_landing_load_it_was_built_from(engine):
    load_canonical_files(engine, macro_runner=_no_macro)
    result = _build(engine)
    assert result.returncode == 0, result.stdout[-2000:]

    landing = _landing_load_id(engine)
    for mart in SERVING_MARTS:
        assert _source_load_ids(engine, mart) == {landing}, mart


def test_a_build_stopped_by_a_store_day_test_leaves_its_serving_marts_behind(
    engine, tmp_path,
):
    """An existing date loaded again, then a build in which a test on
    store_day fails: dbt rebuilds store_day and skips the serving marts
    downstream of it. Their figures are the old ones, and their
    source_load_id is behind the landing maximum, which is how a reader
    tells."""
    load_canonical_files(engine, macro_runner=_no_macro)
    assert _build(engine).returncode == 0
    first = _landing_load_id(engine)
    total_before = _scalar(
        engine, "SELECT total_sales FROM marts.dashboard_summary WHERE section = 'window'",
    )

    _reload_with_store_one_raised(engine, tmp_path, 1000.0)
    reloaded = _landing_load_id(engine)
    assert reloaded > first

    result = _build(engine)
    assert result.returncode != 0
    assert "FAIL" in result.stdout and "assert_store_sales_match_canonical_totals" in result.stdout

    # store_day was rebuilt from the new load...
    assert _scalar(engine, "SELECT max(load_id) FROM marts.store_day") == reloaded
    # ...but the marts downstream of it were skipped: old figures, old load.
    for mart in ("dashboard_summary", "store_summary"):
        assert _source_load_ids(engine, mart) == {first}, mart
    assert _scalar(
        engine, "SELECT total_sales FROM marts.dashboard_summary WHERE section = 'window'",
    ) == total_before
    landing_total = _scalar(
        engine, "SELECT round(sum(total_sales)::numeric, 2) FROM grocery.store_daily_metrics",
    )
    assert float(landing_total) == pytest.approx(total_before + 1000.0, abs=0.005)

    # Marts that do not depend on store_day were rebuilt and say so.
    for mart in ("department_summary", "exception_list"):
        assert _source_load_ids(engine, mart) == {reloaded}, mart
