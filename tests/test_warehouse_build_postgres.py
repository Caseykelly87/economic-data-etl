"""dbt builds against a real PostgreSQL: each serving mart records the
landing load it was built from.

The business rule: a reader must be able to tell a serving mart that is
behind the landing tables from one that is current. Every load, a new
business date or a date loaded again, writes store rows under a new run
id, so ``max(load_id)`` of ``grocery.store_daily_metrics`` moves on every
load. Each serving mart's build writes that value, as it stood when the
mart's inputs were read, to its row of ``marts.mart_builds``; a mart whose
value is below the landing maximum is behind. The value is one row per
mart, so recording it costs the same however many rows the mart has.

dbt runs in its own environment (requirements-warehouse.txt), so these
tests run only when ``KS_DBT_PYTHON`` names that environment's python as
well as ``TEST_DATABASE_URL`` naming a throwaway database.
"""

from __future__ import annotations

import os
import subprocess
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import text

from src.db import create_db_engine
from src.grocery_cli import backfill, load_canonical_files, redetect
from src.grocery_load import sync_promotions
from src.migrate import upgrade_database
from src.sim_ingest import load_promotions
from tests.canonical_tree import PROMOTIONS, write_tree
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
    """The landing load the mart's last build recorded in marts.mart_builds."""
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT source_load_id FROM marts.mart_builds WHERE mart_name = :mart"),
            {"mart": mart},
        ).all()
    return {int(r[0]) for r in rows}


def _is_current(engine, mart: str) -> bool:
    """The currency check the API runs, as one statement."""
    return bool(_scalar(engine, CURRENCY_SQL.replace(":mart", f"'{mart}'")))


# The statement documented for the API (warehouse/README.md): a mart is
# current when its recorded landing load is the landing tables' newest.
CURRENCY_SQL = """
SELECT builds.source_load_id IS NOT DISTINCT FROM landing.load_id
FROM (SELECT max(load_id) AS load_id FROM grocery.store_daily_metrics) AS landing
LEFT JOIN marts.mart_builds AS builds ON builds.mart_name = :mart
"""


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
        assert _is_current(engine, mart), mart


def test_an_incremental_build_leaves_the_rows_of_unchanged_dates_alone(engine, tmp_path):
    """Loading one date again rebuilds that date's flags and records the
    new load once; the other dates' flag rows are not rewritten (their
    row versions, xmin, stay the same)."""
    load_canonical_files(engine, macro_runner=_no_macro)
    assert _build(engine).returncode == 0
    untouched = "SELECT xmin::text FROM marts.exception_list WHERE date <> :d ORDER BY xmin::text"
    with engine.connect() as conn:
        before = conn.execute(text(untouched), {"d": RELOADED}).scalars().all()
        assert not conn.execute(text(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'marts' "
            "AND table_name = 'exception_list' AND column_name = 'source_load_id'"
        )).first()

    _reload_with_store_one_raised(engine, tmp_path, 0.0)
    result = _build(engine)
    assert result.returncode == 0, result.stdout[-2000:]
    reloaded = _landing_load_id(engine)
    with engine.connect() as conn:
        after = conn.execute(text(untouched), {"d": RELOADED}).scalars().all()
    assert after == before
    assert _source_load_ids(engine, "exception_list") == {reloaded}
    assert _is_current(engine, "exception_list")


def test_a_redetect_run_is_rebuilt_by_the_next_build_and_reads_as_current(engine):
    """``redetect`` rewrites flags and moves the run id of every row of
    the dates it changes, without loading store or department values.
    The next build rebuilds those dates, and every serving mart reads as
    current again."""
    load_canonical_files(engine, macro_runner=_no_macro)
    # The canonical files hold no promotion schedule; detection needs it.
    with engine.begin() as conn:
        sync_promotions(conn, 1, load_promotions(PROMOTIONS))
    # A date whose flags are all store-grain rules, so the warehouse's
    # department tests still pass while its flags are missing.
    with engine.begin() as conn:
        stale = conn.execute(text(
            "SELECT date FROM grocery.anomaly_flags GROUP BY date "
            "HAVING count(*) >= 2 AND bool_and(rule_id NOT IN "
            "('department_coverage', 'department_reconciliation', 'gross_margin_band')) "
            "ORDER BY date LIMIT 1"
        )).scalar_one()
        expected = conn.execute(text(
            "SELECT count(*) FROM grocery.anomaly_flags WHERE date = :d"
        ), {"d": stale}).scalar_one()
        conn.execute(text("DELETE FROM grocery.anomaly_flags WHERE date = :d"), {"d": stale})
    result = _build(engine)
    assert result.returncode == 0, result.stdout[-2000:]
    mart_flags = "SELECT count(*) FROM marts.exception_list WHERE date = :d"
    with engine.connect() as conn:
        assert conn.execute(text(mart_flags), {"d": stale}).scalar_one() == 0

    outcome, report = redetect(engine, stale, stale)
    assert outcome.status == "succeeded"
    assert report is not None and report.counts.flags_added == expected
    for mart in SERVING_MARTS:
        assert not _is_current(engine, mart), mart

    result = _build(engine)
    assert result.returncode == 0, result.stdout[-2000:]
    with engine.connect() as conn:
        assert conn.execute(text(mart_flags), {"d": stale}).scalar_one() == expected
    for mart in SERVING_MARTS:
        assert _source_load_ids(engine, mart) == {outcome.run_id}, mart
        assert _is_current(engine, mart), mart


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
        assert not _is_current(engine, mart), mart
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


def _record_last_build(engine, not_before):
    """Record the build that just ran from the files dbt wrote, as the
    daily job does after every build."""
    from src.dbt_results import read_build, record_build

    target = WAREHOUSE / "target"
    build = read_build(target / "run_results.json", target / "manifest.json", not_before)
    return build, record_build(engine, build)


def test_the_recorder_records_a_passing_build_and_one_failed_on_purpose(engine, tmp_path):
    """A real build that passes, then one in which a test fails on
    purpose (store 1's sales raised, so the canonical totals test fails):
    the recorder reads what dbt wrote after each and records both, the
    second as failed with the failing test named and the tests of the
    skipped marts counted as skipped."""
    from datetime import datetime, timezone

    load_canonical_files(engine, macro_runner=_no_macro)
    started = datetime.now(timezone.utc)
    assert _build(engine).returncode == 0
    passed, first = _record_last_build(engine, started)
    assert passed.status == "succeeded"
    assert passed.test_counts["fail"] == passed.test_counts["error"] == 0
    assert first.build_id is not None

    _reload_with_store_one_raised(engine, tmp_path, 1000.0)
    started = datetime.now(timezone.utc)
    result = _build(engine)
    assert result.returncode != 0
    failed, second = _record_last_build(engine, started)
    assert failed.status == "failed"
    assert second.build_id is not None and second.build_id != first.build_id

    with engine.connect() as conn:
        builds = conn.execute(text(
            "SELECT status, tests_fail, tests_skipped, load_id "
            "FROM ops.dbt_builds ORDER BY build_id"
        )).all()
        failing = conn.execute(text(
            "SELECT test_name, failures FROM ops.dbt_test_results "
            "WHERE build_id = :b AND status = 'fail'"
        ), {"b": second.build_id}).all()
    assert [b[0] for b in builds] == ["succeeded", "failed"]
    assert builds[1][1] >= 1 and builds[1][2] >= 1
    assert builds[1][3] == _landing_load_id(engine)
    assert ("assert_store_sales_match_canonical_totals", 1) in [tuple(r) for r in failing]


def test_the_recorder_refuses_the_results_of_an_earlier_build(engine):
    """A results file left by an earlier build is not recorded as this one."""
    from datetime import datetime, timedelta, timezone

    from src.dbt_results import ResultsFileError

    load_canonical_files(engine, macro_runner=_no_macro)
    assert _build(engine).returncode == 0
    with pytest.raises(ResultsFileError, match="from an earlier build"):
        _record_last_build(engine, datetime.now(timezone.utc) + timedelta(seconds=5))


def _tree_with_openings(root: Path, dates: list[date], opens: dict[int, date]) -> Path:
    """A canonical tree in which each store in ``opens`` opens on its date:
    its dimension row says so and it has no rows before it."""
    import pandas as pd

    write_tree(root, dates)
    dim_path = root / "dimensions" / "dim_stores.csv"
    dim = pd.read_csv(dim_path, dtype=str, keep_default_na=False)
    for store_id, opened in opens.items():
        dim.loc[dim["store_id"] == str(store_id), "open_date"] = opened.isoformat()
    dim.to_csv(dim_path, index=False)
    for d in dates:
        folder = root / "daily" / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}"
        for name in ("store_summary.csv", "department_sales.csv"):
            lines = (folder / name).read_text(encoding="utf-8").splitlines()
            kept = [lines[0]] + [
                line for line in lines[1:]
                if not (int(line.split(",")[1]) in opens and d < opens[int(line.split(",")[1])])
            ]
            (folder / name).write_text("\n".join(kept) + "\n", encoding="utf-8")
    return root


def test_stores_that_open_later_count_only_from_their_open_date(engine, tmp_path):
    """Store 8 (value-market, like store 7) opens on the sixth day of a
    40-day window; store 6 (urban-dense) opens after it. The build passes
    its tests; store 6 is in no figure; the value-market trade area counts
    the stores open on the last day and shares each day's sales among the
    stores open that day."""
    window = [date(2024, 1, 1) + timedelta(days=i) for i in range(40)]
    opens = {8: date(2024, 1, 6), 6: date(2024, 3, 1)}
    root = _tree_with_openings(tmp_path / "output", window, opens)
    assert backfill(engine, root, window[0], window[-1], macro_runner=_no_macro).status \
        == "succeeded"
    result = _build(engine)
    assert result.returncode == 0, result.stdout[-3000:]

    with engine.connect() as conn:
        stores = set(conn.execute(text(
            "SELECT store_id FROM marts.store_summary WHERE section = 'store'"
        )).scalars())
        area = conn.execute(text(
            "SELECT store_count, total_sales, avg_sales_per_store FROM marts.dashboard_summary "
            "WHERE section = 'trade_area' AND trade_area_profile = 'value-market'"
        )).one()
        daily = conn.execute(text(
            "SELECT date, sum(total_sales)::numeric AS sales, count(*) AS open "
            "FROM grocery.store_daily_metrics s JOIN grocery.dim_stores d USING (store_id) "
            "WHERE d.trade_area_profile = 'value-market' GROUP BY date"
        )).all()
        window_row = conn.execute(text(
            "SELECT store_days FROM marts.dashboard_summary WHERE section = 'window'"
        )).scalar_one()
        total_stores = conn.execute(text(
            "SELECT DISTINCT total_stores FROM marts.department_summary "
            "WHERE period_grain = 'window'"
        )).scalar_one()
    assert 6 not in stores and 8 in stores
    assert area.store_count == 2
    assert {row.open for row in daily} == {1, 2}
    per_store = sum(Decimal(str(row.sales)) / row.open for row in daily)
    assert area.avg_sales_per_store == pytest.approx(float(per_store), abs=0.006)
    assert window_row == 6 * 40 + 35
    assert total_stores == 7
