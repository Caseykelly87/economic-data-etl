"""A chain with a fourth trade area profile runs end to end with only its
own files: a chain file and a rules file, nothing edited in this repo.

The chain is tests/fixtures/four_profile_chain/: chain.yaml defines a
profile, rural-edge, that the pipeline's config never names, and two of
its five stores have it (one opens inside the window). output/ is the
sim's backfill of that file, and detection_rules.yaml carries bands for
all four profiles. The load is the real one (ingest, data quality rules,
detection, Postgres), and the second test builds and tests every dbt
model on the result.

The load needs ``TEST_DATABASE_URL``; the dbt build also needs
``KS_DBT_PYTHON`` (dbt runs in its own environment), as in
tests/test_warehouse_build_postgres.py.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from sqlalchemy import text

from src.db import create_db_engine
from src.detect_rules import DEFAULT_RULES_PATH
from src.grocery_cli import backfill
from src.migrate import upgrade_database
from tests.postgres_support import reset_database, url_or_skip
from tests.test_warehouse_build_postgres import _build, dbt_python_or_skip

pytestmark = pytest.mark.postgres

CHAIN = Path(__file__).resolve().parent / "fixtures" / "four_profile_chain"
OUTPUT = CHAIN / "output"
RULES = CHAIN / "detection_rules.yaml"
START, END = date(2025, 3, 1), date(2025, 3, 21)
STORE_5_OPENS = date(2025, 3, 10)


def _no_macro() -> str:
    raise AssertionError("the macro refresh must not run in these tests")


@pytest.fixture
def engine():
    url = url_or_skip()
    eng = create_db_engine(url)
    reset_database(eng)
    upgrade_database(url)
    yield eng
    reset_database(eng)
    eng.dispose()


def _rows(engine, sql: str) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(sql))]


def _load(engine, rules: Path = RULES):
    return backfill(engine, OUTPUT, START, END, rules_path=rules, macro_runner=_no_macro)


def test_a_fourth_profile_loads_validates_and_is_judged_by_its_own_bands(engine):
    outcome = _load(engine)

    assert outcome.status == "succeeded", outcome.detail
    assert _rows(engine, "SELECT chain_id FROM ops.pipeline_runs") == [("four-profile-test",)]
    assert _rows(
        engine,
        "SELECT store_id, trade_area_profile FROM grocery.dim_stores "
        "WHERE trade_area_profile = 'rural-edge' ORDER BY store_id",
    ) == [(4, "rural-edge"), (5, "rural-edge")]
    # 4 stores on 21 days, and the store that opens on 2025-03-10 on 12.
    assert outcome.counts.store == 4 * 21 + 12
    assert _rows(
        engine, "SELECT min(date) FROM grocery.store_daily_metrics WHERE store_id = 5",
    ) == [(STORE_5_OPENS,)]
    # The sim broke store 4's department 9 sum on 2025-03-07; the
    # rural-edge store went through detection like any other.
    assert ("department_reconciliation",) in _rows(
        engine,
        "SELECT rule_id FROM grocery.anomaly_flags "
        "WHERE store_id = 4 AND date = DATE '2025-03-07'",
    )
    # Rural-edge labor share and baskets sit above every built-in
    # profile's band (highest tops: labor 0.1368, basket $41.70) and
    # inside rural-edge's own, so judged by its own bands they raise no
    # labor or ticket flag; judged by any other profile's, every day would.
    ((lowest_labor, lowest_basket),) = _rows(
        engine,
        "SELECT min(labor_cost_pct), min(avg_basket_size) "
        "FROM grocery.store_daily_metrics WHERE store_id IN (4, 5)",
    )
    assert lowest_labor > 0.1368 and lowest_basket > 41.70
    assert _rows(
        engine,
        "SELECT count(*) FROM grocery.anomaly_flags WHERE store_id IN (4, 5) "
        "AND rule_id IN ('labor_pct_band', 'avg_ticket_band')",
    ) == [(0,)]


def test_rules_without_a_band_for_the_profile_stop_the_load_and_name_it(engine):
    outcome = _load(engine, rules=DEFAULT_RULES_PATH)

    assert outcome.status == "failed"
    assert "store 4 (profile rural-edge)" in (outcome.detail or "")
    assert _rows(engine, "SELECT count(*) FROM grocery.store_daily_metrics") == [(0,)]


def test_the_warehouse_builds_and_tests_every_model_on_a_fourth_profile(engine):
    dbt_python_or_skip()
    assert _load(engine).status == "succeeded"

    result = _build(engine)

    assert result.returncode == 0, result.stdout[-4000:]
    # The profiles seed lists three profiles; the fourth sorts after them.
    assert _rows(
        engine,
        "SELECT trade_area_profile, sort_order, store_count FROM marts.dashboard_summary "
        "WHERE section = 'trade_area' ORDER BY sort_order",
    ) == [
        ("suburban-family", 1, 1),
        ("urban-dense", 2, 1),
        ("value-market", 3, 1),
        ("rural-edge", 4, 2),
    ]
    assert _rows(
        engine,
        "SELECT store_id, trade_area_profile FROM marts.store_summary "
        "WHERE section = 'store' AND store_id IN (4, 5) ORDER BY store_id",
    ) == [(4, "rural-edge"), (5, "rural-edge")]
