"""Re-detecting later dates after a reload, and the redetect command.

The business rule: after any sequence of loads, the stored flags equal
one batch detection over the stored rows. A reload inside the loaded
window changes the look-back windows of later dates (the z-score's next
28 rows, yoy_comp 364 days on), so the load detects those dates again in
the same transaction and rewrites only the dates whose flags change.
``redetect`` does the same for a range from the database alone.
"""

from __future__ import annotations

import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

from src.db import create_db_engine
from src.detect_rules import detect_range, load_rules_config, rules_path_for_chain
from src.grocery_cli import backfill, main, redetect, redetect_dry_run
from src.migrate import upgrade_database
from src.redetect import dependent_ranges, merge_ranges
from src.schemas import ANOMALY_FLAG_COLUMNS
from src.sim_ingest import date_range, load_promotions
from tests.canonical_tree import DEPARTMENT, DIM_STORES, FLAGS, PROMOTIONS, STORE, write_tree
from tests.postgres_support import clean_database, reset_database, url_or_skip

pytestmark = pytest.mark.postgres

START = date(2024, 1, 1)
LOADED_END = date(2025, 3, 31)
# The reloaded date, and the date one year (364 days) on.
CHANGED = date(2024, 3, 10)
YEAR_ON = CHANGED + timedelta(days=364)
CHANGED_STORE = 1


def _no_macro() -> str:
    raise AssertionError("the macro refresh must not run")


@pytest.fixture(scope="module")
def migrated_url():
    url = url_or_skip()
    eng = create_db_engine(url)
    reset_database(eng)
    upgrade_database(url)
    yield url
    reset_database(eng)
    eng.dispose()


@pytest.fixture
def engine(migrated_url):
    eng = create_db_engine(migrated_url)
    clean_database(eng)
    yield eng
    eng.dispose()


@pytest.fixture(scope="module")
def tree(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("sim") / "output"
    return write_tree(root, date_range(START, LOADED_END))


@pytest.fixture(scope="module")
def changed_tree(tmp_path_factory, tree) -> Path:
    """The same tree with one store's sales on CHANGED raised by 60%."""
    root = tmp_path_factory.mktemp("changed") / "output"
    shutil.copytree(tree, root)
    path = root / "daily" / f"{CHANGED:%Y/%m/%d}" / "store_summary.csv"
    lines = path.read_text(encoding="utf-8").splitlines()
    out = [lines[0]]
    for line in lines[1:]:
        cells = line.split(",")
        if int(cells[1]) == CHANGED_STORE:
            cells[2] = repr(float(cells[2]) * 1.6)
        out.append(",".join(cells))
    path.write_text("\n".join(out) + "\n", encoding="utf-8")
    return root


def _rules() -> dict:
    return load_rules_config(rules_path_for_chain(None))


def _stored(engine, table_columns: tuple[str, ...] = ANOMALY_FLAG_COLUMNS) -> pd.DataFrame:
    with engine.connect() as conn:
        rows = conn.execute(text(
            f"SELECT {', '.join(table_columns)} FROM grocery.anomaly_flags "
            "WHERE date BETWEEN :s AND :e ORDER BY date, line_no"
        ), {"s": START, "e": LOADED_END}).fetchall()
    df = pd.DataFrame(rows, columns=list(table_columns))
    for column in df.columns:
        if column not in ("date", "rule_id", "severity_level"):
            df[column] = pd.to_numeric(df[column])
    return df


def _batch(store: pd.DataFrame) -> pd.DataFrame:
    """One batch detection over the window's rows."""
    in_window = (store["date"] >= START) & (store["date"] <= LOADED_END)
    departments = DEPARTMENT[(DEPARTMENT["date"] >= START) & (DEPARTMENT["date"] <= LOADED_END)]
    flags = detect_range(
        store.iloc[0:0], store[in_window].reset_index(drop=True),
        departments.reset_index(drop=True), DIM_STORES, _rules(),
        start=START, end=LOADED_END, promotions_df=load_promotions(PROMOTIONS),
    )
    return flags.reset_index(drop=True)


def _changed_store() -> pd.DataFrame:
    store = STORE.copy()
    mask = (store["date"] == CHANGED) & (store["store_id"] == CHANGED_STORE)
    store.loc[mask, "total_sales"] = store.loc[mask, "total_sales"] * 1.6
    # The ETL derives the basket from sales and transactions.
    store.loc[mask, "avg_basket_size"] = (
        store.loc[mask, "total_sales"] / store.loc[mask, "transaction_count"]
    )
    return store


def _scalar(engine, sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def _load_ids(engine, table: str, start: date, end: date) -> set[int]:
    with engine.connect() as conn:
        return {r[0] for r in conn.execute(text(
            f"SELECT DISTINCT load_id FROM grocery.{table} WHERE date BETWEEN :s AND :e"
        ), {"s": start, "e": end})}


# ---------------------------------------------------------------------------
# Re-detection inside a load
# ---------------------------------------------------------------------------


def test_the_batch_baseline_is_the_canonical_flags():
    """The comparison below is only meaningful if a batch run over the
    unchanged rows gives the committed flags."""
    expected = FLAGS[(FLAGS["date"] >= START) & (FLAGS["date"] <= LOADED_END)]
    pd.testing.assert_frame_equal(
        _batch(STORE), expected.reset_index(drop=True), check_exact=True, check_dtype=False,
    )


def test_a_changed_reload_leaves_the_flags_equal_to_a_batch_run(engine, tree, changed_tree):
    first = backfill(engine, tree, START, LOADED_END, macro_runner=_no_macro)
    outcome = backfill(engine, changed_tree, CHANGED, CHANGED, macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    pd.testing.assert_frame_equal(
        _stored(engine), _batch(_changed_store()), check_exact=True, check_dtype=False,
    )
    redetected = outcome.counts.redetected
    assert redetected.dates >= 1
    assert outcome.detail == redetected.describe()
    # yoy_comp a year on now compares with the raised day.
    with engine.connect() as conn:
        yoy = conn.execute(text(
            "SELECT count(*) FROM grocery.anomaly_flags "
            "WHERE date = :d AND store_id = :s AND rule_id = 'yoy_comp'"
        ), {"d": YEAR_ON, "s": CHANGED_STORE}).scalar_one()
    assert yoy == 1
    assert outcome.run_id in _load_ids(engine, "anomaly_flags", YEAR_ON, YEAR_ON)
    assert outcome.run_id in _load_ids(engine, "store_daily_metrics", YEAR_ON, YEAR_ON)
    # Every row of a re-detected date carries the run's id; values stay.
    assert _load_ids(engine, "department_daily_metrics", YEAR_ON, YEAR_ON) == {outcome.run_id}
    untouched = date(2024, 9, 1)
    assert _load_ids(engine, "department_daily_metrics", untouched, untouched) == {first.run_id}


def test_only_the_dates_whose_flags_change_are_rewritten(engine, tree, changed_tree):
    first = backfill(engine, tree, START, LOADED_END, macro_runner=_no_macro)
    outcome = backfill(engine, changed_tree, CHANGED, CHANGED, macro_runner=_no_macro)
    with engine.connect() as conn:
        rewritten = {r[0] for r in conn.execute(text(
            "SELECT DISTINCT date FROM grocery.store_daily_metrics "
            "WHERE load_id = :run AND date <> :d"
        ), {"run": outcome.run_id, "d": CHANGED})}
    assert len(rewritten) == outcome.counts.redetected.dates
    assert all(d > CHANGED for d in rewritten)
    untouched = date(2024, 9, 1)
    assert untouched not in rewritten
    assert _load_ids(engine, "store_daily_metrics", untouched, untouched) == {first.run_id}


def test_an_unchanged_reload_rewrites_no_later_date(engine, tree):
    first = backfill(engine, tree, START, LOADED_END, macro_runner=_no_macro)
    outcome = backfill(engine, tree, CHANGED, CHANGED, macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    assert outcome.counts.redetected.dates == 0
    assert outcome.detail is None
    after = CHANGED + timedelta(days=1)
    for table in ("store_daily_metrics", "anomaly_flags"):
        assert _load_ids(engine, table, after, LOADED_END) == {first.run_id}, table


def test_appending_has_no_later_dates_to_detect(engine, tree, monkeypatch):
    backfill(engine, tree, START, date(2024, 6, 30), macro_runner=_no_macro)
    from src import redetect as module

    def fail(*_args, **_kwargs):
        raise AssertionError("an append must not re-detect")

    monkeypatch.setattr(module, "redetect_range", fail)
    outcome = backfill(engine, tree, date(2024, 7, 1), date(2024, 7, 31), macro_runner=_no_macro)
    assert outcome.status == "succeeded"


# ---------------------------------------------------------------------------
# Which dates depend on a range
# ---------------------------------------------------------------------------


def test_dependent_ranges_cover_the_next_28_rows_and_the_dates_a_year_on(engine, tree):
    backfill(engine, tree, START, LOADED_END, macro_runner=_no_macro)
    with engine.connect() as conn:
        assert dependent_ranges(conn, CHANGED, CHANGED, 28) == [
            (CHANGED + timedelta(days=1), CHANGED + timedelta(days=28)),
            (YEAR_ON, YEAR_ON),
        ]
        # Ranges stop at the last loaded date.
        assert dependent_ranges(conn, date(2025, 3, 1), date(2025, 3, 20), 28) == [
            (date(2025, 3, 21), LOADED_END),
        ]
        assert dependent_ranges(conn, LOADED_END, LOADED_END, 28) == []
        # A range whose year-on dates meet its own 28 days merges into one.
        assert dependent_ranges(conn, date(2024, 1, 1), date(2024, 12, 20), 28) == [
            (date(2024, 12, 21), LOADED_END),
        ]


def test_merge_ranges_joins_overlapping_and_touching_ranges():
    d = date(2024, 1, 1)
    day = timedelta(days=1)
    ranges = [(d + 19 * day, d + 20 * day), (d, d + 4 * day), (d + 5 * day, d + 8 * day)]
    assert merge_ranges(ranges) == [(d, d + 8 * day), (d + 19 * day, d + 20 * day)]
    assert merge_ranges([(d, d + 9 * day), (d + 2 * day, d + 3 * day)]) == [(d, d + 9 * day)]
    assert merge_ranges([]) == []


# ---------------------------------------------------------------------------
# The redetect command
# ---------------------------------------------------------------------------


def _drop_flags_of(engine, d: date) -> int:
    with engine.begin() as conn:
        return conn.execute(
            text("DELETE FROM grocery.anomaly_flags WHERE date = :d"), {"d": d},
        ).rowcount


def _busy_date() -> date:
    """A date in the window with at least two flags."""
    in_window = FLAGS[(FLAGS["date"] >= START) & (FLAGS["date"] <= date(2024, 6, 30))]
    counts = in_window.groupby("date").size()
    return counts[counts >= 2].index[0]


def test_a_dry_run_reports_the_changes_and_keeps_nothing(engine, tree):
    backfill(engine, tree, START, date(2024, 6, 30), macro_runner=_no_macro)
    stale = _busy_date()
    removed = _drop_flags_of(engine, stale)
    runs = _scalar(engine, "SELECT count(*) FROM ops.pipeline_runs")

    report = redetect_dry_run(engine, START, date(2024, 6, 30))

    assert (report.counts.dates, report.counts.flags_added, report.counts.flags_removed) == (
        1, removed, 0,
    )
    assert sum(after - before for before, after in report.by_rule.values()) == removed
    assert _scalar(engine, "SELECT count(*) FROM grocery.anomaly_flags WHERE date = :d",
                   d=stale) == 0
    assert _scalar(engine, "SELECT count(*) FROM ops.pipeline_runs") == runs


def test_redetect_restores_stale_flags_once_and_records_its_run(engine, tree):
    first = backfill(engine, tree, START, date(2024, 6, 30), macro_runner=_no_macro)
    stale = _busy_date()
    removed = _drop_flags_of(engine, stale)

    outcome, report = redetect(engine, START, date(2024, 6, 30), trigger="manual")

    assert outcome.status == "succeeded"
    assert report is not None and report.counts.dates == 1
    expected = FLAGS[(FLAGS["date"] >= START) & (FLAGS["date"] <= date(2024, 6, 30))]
    stored = _stored(engine)
    pd.testing.assert_frame_equal(
        stored[stored["date"] <= date(2024, 6, 30)].reset_index(drop=True),
        expected.reset_index(drop=True), check_exact=True, check_dtype=False,
    )
    with engine.connect() as conn:
        run = conn.execute(text(
            "SELECT * FROM ops.pipeline_runs WHERE run_id = :r"
        ), {"r": outcome.run_id}).mappings().one()
    assert run["status"] == "succeeded"
    assert run["trigger"] == "manual"
    assert run["rows_flags"] == removed
    assert run["business_date_from"] is None and run["business_date_to"] is None
    assert run["detail"].startswith("redetect 2024-01-01..2024-06-30: 1 date(s) changed")
    for table in ("store_daily_metrics", "department_daily_metrics", "anomaly_flags"):
        assert _load_ids(engine, table, stale, stale) == {outcome.run_id}, table
    other = stale + timedelta(days=1)
    assert _load_ids(engine, "store_daily_metrics", other, other) == {first.run_id}

    again, second = redetect(engine, START, date(2024, 6, 30))
    assert again.status == "succeeded"
    assert second is not None and second.counts.dates == 0


def test_redetect_counts_triage_rows_whose_flag_goes_and_keeps_them(engine, tree):
    backfill(engine, tree, START, date(2024, 6, 30), macro_runner=_no_macro)
    d = date(2024, 2, 1)
    with engine.begin() as conn:
        run = conn.execute(text("SELECT max(run_id) FROM ops.pipeline_runs")).scalar_one()
        conn.execute(text(
            "INSERT INTO grocery.anomaly_flags VALUES "
            "(:d, 2, 'revenue_band', 1.0, 2.0, 3.0, 1.0, 1.0, 'info', :run, 99)"
        ), {"d": d, "run": run})
        # Test set-up only: the triage triggers need a signed-in member.
        conn.execute(text("SET LOCAL session_replication_role = replica"))
        workspace = conn.execute(text(
            "INSERT INTO triage.workspaces (kind, created_by) VALUES ('main', 'migration') "
            "RETURNING workspace_id"
        )).scalar_one()
        conn.execute(text(
            "INSERT INTO triage.exception_triage "
            "(workspace_id, flag_date, store_id, rule_id, updated_by) "
            "VALUES (:w, :d, 2, 'revenue_band', 'test_user')"
        ), {"w": workspace, "d": d})

    outcome, report = redetect(engine, d, d)

    assert outcome.status == "succeeded"
    assert report is not None
    assert report.counts.flags_removed == 1
    assert report.triage_rows_without_flag == 1
    assert _scalar(engine, "SELECT count(*) FROM triage.exception_triage") == 1


def test_redetect_refuses_a_range_outside_the_loaded_dates(engine, tree):
    backfill(engine, tree, START, date(2024, 6, 30), macro_runner=_no_macro)
    outcome, report = redetect(engine, date(2024, 6, 1), date(2024, 7, 5))
    assert outcome.status == "failed"
    assert report is None
    assert "inside the loaded dates" in (outcome.detail or "")


def test_cli_redetect_prints_its_report(engine, tree, monkeypatch, capsys):
    backfill(engine, tree, START, date(2024, 3, 31), macro_runner=_no_macro)
    monkeypatch.setenv("DATABASE_URL", engine.url.render_as_string(hide_password=False))
    capsys.readouterr()

    assert main(["redetect", "--start", "2024-01-01", "--end", "2024-03-31", "--dry-run"]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    (report,) = [line for line in lines if "dry_run" in line]
    assert report["dry_run"] is True
    assert report["dates_changed"] == 0
    assert all(v["before"] == v["after"] for v in report["flags_by_rule"].values())

    assert main(["redetect", "--start", "2024-01-01", "--end", "2024-03-31"]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    (report,) = [line for line in lines if "dry_run" in line]
    assert report["dry_run"] is False

    with pytest.raises(SystemExit) as exc:
        main(["redetect", "--start", "2024-03-31", "--end", "2024-01-01"])
    assert exc.value.code == 2
    assert main(["redetect", "--start", "2023-12-01", "--end", "2024-01-31", "--dry-run"]) == 1


def test_redetect_refuses_a_database_without_the_promotion_schedule(engine):
    """load-canonical stores no promotion schedule; without it every
    promoted department would be judged against the regular margin band."""
    from src.grocery_cli import load_canonical_files

    load_canonical_files(engine, macro_runner=_no_macro)
    outcome, report = redetect(engine, START, date(2024, 1, 31))
    assert outcome.status == "failed"
    assert report is None
    assert "promotion schedule is not loaded" in (outcome.detail or "")
