"""The grocery database load against a real PostgreSQL.

The business rules:

* the database slice for a window equals the committed canonical files
  (rows, order through ``line_no``, values to the bit), whether the
  window is loaded in one batch or one day at a time;
* re-loading a date changes nothing but ``load_id``;
* a failure part way through a date leaves the database as it was;
* ``run-daily`` fills every missing date after the last loaded one, and
  reads only its own dates from a sim folder that holds others.

The sim tree is rebuilt from the canonical files (tests/canonical_tree.py)
because CI has no sim checkout.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import event, text

from src import grocery_load
from src.db import create_db_engine
from src.grocery_cli import (
    backfill,
    load_canonical_files,
    main,
    pending_dates,
    run_daily,
    yesterday_in_business_timezone,
)
from src.migrate import upgrade_database
from src.schemas import (
    ANOMALY_FLAG_COLUMNS,
    DEPARTMENT_DAILY_METRICS_COLUMNS,
    STORE_DAILY_METRICS_COLUMNS,
)
from src.sim_ingest import date_range
from tests import canonical_tree
from tests.canonical_tree import DEPARTMENT, FLAGS, STORE, canonical_slice, write_tree
from tests.postgres_support import clean_database, reset_database, url_or_skip

pytestmark = pytest.mark.postgres

WINDOW_START, WINDOW_END = date(2024, 1, 1), date(2025, 12, 31)


def _no_macro() -> str:
    raise AssertionError("the macro refresh must not run without --with-macro")


@pytest.fixture(scope="module")
def migrated_url():
    """The test database, reset and migrated once for this module."""
    url = url_or_skip()
    eng = create_db_engine(url)
    reset_database(eng)
    upgrade_database(url)
    yield url
    reset_database(eng)
    eng.dispose()


@pytest.fixture
def engine(migrated_url):
    """An engine on a migrated database whose tables are all empty."""
    eng = create_db_engine(migrated_url)
    clean_database(eng)
    yield eng
    eng.dispose()


@pytest.fixture(scope="module")
def window_tree(tmp_path_factory) -> Path:
    """The whole frozen window as a sim tree, built once per module."""
    root = tmp_path_factory.mktemp("sim") / "output"
    return write_tree(root, date_range(WINDOW_START, WINDOW_END))


def _table(engine, table: str, columns: tuple[str, ...], start: date, end: date) -> pd.DataFrame:
    with engine.connect() as conn:
        rows = conn.execute(text(
            f"SELECT {', '.join(columns)} FROM grocery.{table} "
            "WHERE date BETWEEN :s AND :e ORDER BY date, line_no"
        ), {"s": start, "e": end}).fetchall()
    df = pd.DataFrame(rows, columns=list(columns))
    for column in df.columns:
        if column not in ("date", "rule_id", "severity_level"):
            df[column] = pd.to_numeric(df[column])
    return df


def assert_database_equals_canonical(engine, start: date, end: date) -> None:
    """Rows, order (date, line_no) and values to the bit."""
    for table, columns, frame in (
        ("store_daily_metrics", STORE_DAILY_METRICS_COLUMNS, STORE),
        ("department_daily_metrics", DEPARTMENT_DAILY_METRICS_COLUMNS, DEPARTMENT),
        ("anomaly_flags", ANOMALY_FLAG_COLUMNS, FLAGS),
    ):
        pd.testing.assert_frame_equal(
            _table(engine, table, columns, start, end),
            canonical_slice(frame, start, end),
            check_dtype=False, check_exact=True, obj=table,
        )


def _scalar(engine, sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def _last_run(engine) -> dict:
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT * FROM ops.pipeline_runs ORDER BY run_id DESC LIMIT 1"
        )).mappings().one()
    return dict(row)


def test_backfill_of_the_window_in_one_batch_equals_the_canonical_files(engine, window_tree):
    outcome = backfill(engine, window_tree, WINDOW_START, WINDOW_END, macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    assert (outcome.counts.store, outcome.counts.department, outcome.counts.flags) == (
        5848, 58421, 476,
    )
    assert_database_equals_canonical(engine, WINDOW_START, WINDOW_END)
    run = _last_run(engine)
    assert run["status"] == "succeeded" and run["macro_status"] == "skipped"
    assert (run["business_date_from"], run["business_date_to"]) == (WINDOW_START, WINDOW_END)
    assert (run["rows_store"], run["rows_department"], run["rows_flags"]) == (5848, 58421, 476)
    assert _scalar(engine, "SELECT count(DISTINCT load_id) FROM grocery.anomaly_flags") == 1


def test_dim_stores_and_promotions_are_landed(engine, window_tree):
    backfill(engine, window_tree, date(2024, 1, 1), date(2024, 1, 3), macro_runner=_no_macro)
    with engine.connect() as conn:
        stores = conn.execute(text(
            "SELECT store_id, street, subdivision, zip, county_fips, open_date, close_date, "
            "region FROM grocery.dim_stores ORDER BY 1"
        )).fetchall()
    assert len(stores) == len(pd.read_csv(canonical_tree.DIM_STORES_CSV))
    assert stores[0] == (
        1, "Manchester Rd", "Kirkwood", "63122", "29189", date(2009, 4, 15), None,
        "St. Louis County West",
    )
    promos = pd.read_csv(canonical_tree.PROMOTIONS)
    assert _scalar(engine, "SELECT count(*) FROM grocery.promotions") == len(promos)


def _chain_ids(engine) -> list[str | None]:
    with engine.connect() as conn:
        return list(conn.execute(text(
            "SELECT chain_id FROM ops.pipeline_runs ORDER BY run_id"
        )).scalars())


def test_each_run_records_the_chain_its_input_was_generated_for(engine, tmp_path):
    named = write_tree(tmp_path / "named", [date(2024, 1, 1)], chain_id="reference-8")
    unnamed = write_tree(tmp_path / "unnamed", [date(2024, 1, 2)])
    backfill(engine, named, date(2024, 1, 1), date(2024, 1, 1), macro_runner=_no_macro)
    run_daily(engine, unnamed, date(2024, 1, 2), macro_runner=_no_macro)
    assert _chain_ids(engine) == ["reference-8", None]


def test_the_canonical_files_are_recorded_as_the_reference_chain(engine):
    load_canonical_files(engine, macro_runner=_no_macro)
    assert _chain_ids(engine) == ["reference-8"]


@pytest.mark.parametrize("chain_id, rules_file", [
    ("knot-shore", "config/chains/knot-shore/detection_rules.yaml"),
    ("reference-8", "config/detection_rules.yaml"),
    (None, "config/detection_rules.yaml"),
])
def test_a_load_judges_a_chain_by_its_own_rules(
    engine, tmp_path, monkeypatch, chain_id, rules_file,
):
    from src import grocery_cli

    read: list[Path] = []
    real = grocery_cli.load_rules_config
    monkeypatch.setattr(
        grocery_cli, "load_rules_config", lambda path: read.append(Path(path)) or real(path),
    )
    tree = write_tree(tmp_path / "t", [date(2024, 1, 1)], chain_id=chain_id)
    assert backfill(
        engine, tree, date(2024, 1, 1), date(2024, 1, 1), macro_runner=_no_macro,
    ).status == "succeeded"
    assert read == [canonical_tree.REPO_ROOT / rules_file]


def test_a_load_of_another_chain_is_refused_and_writes_nothing(engine, tmp_path):
    """Two chains' stores in one database would mix their histories."""
    backfill(
        engine, write_tree(tmp_path / "a", [date(2024, 1, 1)], chain_id="reference-8"),
        date(2024, 1, 1), date(2024, 1, 1), macro_runner=_no_macro,
    )
    other = write_tree(tmp_path / "b", [date(2024, 1, 2)], chain_id="knot-shore")
    outcome = run_daily(engine, other, date(2024, 1, 2), macro_runner=_no_macro)
    assert outcome.status == "failed"
    assert "another chain" in outcome.detail
    assert "knot-shore" in outcome.detail and "reference-8" in outcome.detail
    assert _chain_ids(engine) == ["reference-8", "knot-shore"]
    assert _scalar(engine, "SELECT max(date) FROM grocery.store_daily_metrics") == date(2024, 1, 1)


def _store_rows(engine) -> int:
    return _scalar(engine, "SELECT count(*) FROM grocery.store_daily_metrics")


def test_history_with_no_recorded_chain_is_the_reference_chain(engine, tmp_path):
    """The reviewer's case: a database loaded before runs recorded their
    chain (canonical files, then daily reference runs) is migrated, and
    the knot-shore output is loaded onto it by hand. Its history is the
    reference chain, so the load is refused, naming both chains, and
    writes nothing."""
    load_canonical_files(engine, macro_runner=_no_macro)
    with engine.begin() as conn:
        conn.execute(text("UPDATE ops.pipeline_runs SET chain_id = NULL"))
    before = _store_rows(engine)

    knot_shore = write_tree(tmp_path / "ks", [date(2026, 1, 1)], chain_id="knot-shore")
    outcome = run_daily(engine, knot_shore, date(2026, 1, 1), macro_runner=_no_macro)

    assert outcome.status == "failed"
    assert "knot-shore" in outcome.detail and "reference-8" in outcome.detail
    assert _store_rows(engine) == before
    assert _scalar(engine, "SELECT max(date) FROM grocery.store_daily_metrics") \
        == date(2025, 12, 31)


def test_the_reference_chain_still_loads_onto_history_with_no_recorded_chain(
    engine, tmp_path,
):
    unnamed = write_tree(tmp_path / "old", [date(2024, 1, 1)])
    backfill(engine, unnamed, date(2024, 1, 1), date(2024, 1, 1), macro_runner=_no_macro)
    named = write_tree(tmp_path / "new", [date(2024, 1, 2)], chain_id="reference-8")
    outcome = run_daily(engine, named, date(2024, 1, 2), macro_runner=_no_macro)
    assert outcome.status == "succeeded"
    assert _chain_ids(engine) == [None, "reference-8"]


def test_a_database_with_no_grocery_history_takes_any_chain(engine, tmp_path):
    tree = write_tree(tmp_path / "ks", [date(2024, 1, 1)], chain_id="knot-shore")
    outcome = backfill(engine, tree, date(2024, 1, 1), date(2024, 1, 1), macro_runner=_no_macro)
    assert outcome.status == "succeeded"
    assert _chain_ids(engine) == ["knot-shore"]


def test_a_first_load_that_failed_part_way_still_names_the_chain(engine, tmp_path):
    """run-daily keeps the dates it committed before a failure, so its
    chain is the database's even though the run failed; a later run of
    the same chain carries on, another chain is refused."""
    backfill(
        engine, write_tree(tmp_path / "seed", [date(2024, 1, 1)], chain_id="knot-shore"),
        date(2024, 1, 1), date(2024, 1, 1), macro_runner=_no_macro,
    )
    # 2024-01-02 loads, 2024-01-03 has no folder: the run fails part-way.
    partial = write_tree(tmp_path / "partial", [date(2024, 1, 2)], chain_id="knot-shore")
    first = run_daily(engine, partial, date(2024, 1, 3), macro_runner=_no_macro)
    assert first.status == "failed" and first.date_to == date(2024, 1, 2)
    # Leave the failed run as the only one that names a chain.
    with engine.begin() as conn:
        conn.execute(text("UPDATE ops.pipeline_runs SET chain_id = NULL WHERE run_id = 1"))

    same = write_tree(tmp_path / "same", [date(2024, 1, 3)], chain_id="knot-shore")
    assert run_daily(engine, same, date(2024, 1, 3), macro_runner=_no_macro).status \
        == "succeeded"
    other = write_tree(tmp_path / "other", [date(2024, 1, 4)], chain_id="reference-8")
    refused = run_daily(engine, other, date(2024, 1, 4), macro_runner=_no_macro)
    assert refused.status == "failed"
    assert "knot-shore" in refused.detail and "reference-8" in refused.detail


def _promotion_writes(engine) -> list[str]:
    """Collects every DELETE or INSERT aimed at grocery.promotions."""
    seen: list[str] = []

    @event.listens_for(engine, "before_cursor_execute")
    def record(conn, cursor, statement, parameters, context, executemany):
        head = statement.lstrip().upper()
        if "GROCERY.PROMOTIONS" in head and head.startswith(("DELETE", "INSERT")):
            seen.append(statement.split()[0].upper())

    return seen


def _promotion_rows(engine) -> list[tuple]:
    with engine.connect() as conn:
        return conn.execute(text(
            "SELECT department_id, start_date, end_date FROM grocery.promotions ORDER BY 1, 2, 3"
        )).fetchall()


def test_an_unchanged_schedule_is_not_rewritten_by_later_loads(engine, window_tree):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 3), macro_runner=_no_macro)
    first_load_id = _scalar(engine, "SELECT min(load_id) FROM grocery.promotions")
    rows_before = _promotion_rows(engine)
    writes = _promotion_writes(engine)

    outcome = run_daily(engine, window_tree, date(2024, 1, 10), macro_runner=_no_macro)

    assert outcome.status == "succeeded" and outcome.counts.store == 7 * 8
    assert writes == []
    assert _promotion_rows(engine) == rows_before
    assert _scalar(engine, "SELECT max(load_id) FROM grocery.promotions") == first_load_id


def test_a_changed_schedule_is_written_once_for_a_multi_date_run(
    engine, window_tree, tmp_path,
):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 3), macro_runner=_no_macro)
    tree = write_tree(tmp_path / "output", date_range(date(2024, 1, 4), date(2024, 1, 8)))
    csv = tree / "promotions" / "promotions.csv"
    schedule = pd.read_csv(csv)
    extra = schedule.iloc[[0]].copy()
    extra["department_id"] = 99
    pd.concat([schedule, extra]).to_csv(csv, index=False)
    writes = _promotion_writes(engine)

    outcome = run_daily(engine, tree, date(2024, 1, 8), macro_runner=_no_macro)

    assert outcome.status == "succeeded" and outcome.counts.store == 5 * 8
    assert writes == ["DELETE", "INSERT"]
    rows = _promotion_rows(engine)
    assert len(rows) == len(schedule) + 1 and rows[-1][0] == 99
    assert _scalar(engine, "SELECT count(DISTINCT load_id) FROM grocery.promotions") == 1
    assert _scalar(engine, "SELECT max(load_id) FROM grocery.promotions") == outcome.run_id


def test_canonical_load_leaves_promotions_empty_and_a_sim_load_fills_them(
    engine, window_tree,
):
    """The canonical files hold no promotion schedule and a canonical load
    runs no detection, so there is nothing to record; the first load from
    a sim tree records the schedule its detection used."""
    load_canonical_files(engine, macro_runner=_no_macro)
    assert _scalar(engine, "SELECT count(*) FROM grocery.promotions") == 0

    backfill(engine, window_tree, WINDOW_END, WINDOW_END, macro_runner=_no_macro)

    promos = pd.read_csv(canonical_tree.PROMOTIONS)
    assert _scalar(engine, "SELECT count(*) FROM grocery.promotions") == len(promos)
    assert_database_equals_canonical(engine, WINDOW_START, WINDOW_END)


def test_load_canonical_equals_the_canonical_files(engine):
    outcome = load_canonical_files(engine, macro_runner=_no_macro)
    assert outcome.status == "succeeded"
    assert_database_equals_canonical(engine, WINDOW_START, WINDOW_END)
    assert _scalar(engine, "SELECT max(date) FROM grocery.store_daily_metrics") == WINDOW_END


def _rows_as_text(engine, table: str) -> list[str]:
    """Each row as Postgres prints it (floats in their shortest exact
    form, so -0.0, infinity and the last bit all show), run id removed."""
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(text(
            f"SELECT (t.*)::text FROM (SELECT * FROM grocery.{table}) t "
            "ORDER BY date, line_no, t::text"
        ))]


def _insert_row_by_row(conn, table, df, columns, run_id) -> int:
    """The reference path: one parameterised INSERT per row, values
    converted by the driver."""
    line_no = df.groupby("date", sort=False).cumcount()
    rows = []
    for values, n in zip(df[list(columns)].itertuples(index=False, name=None), line_no):
        row = {c: grocery_load._clean(v) for c, v in zip(columns, values)}
        rows.append({**row, "load_id": run_id, "line_no": int(n)})
    if rows:
        conn.execute(table.insert(), rows)
    return len(rows)


def test_copy_writes_exactly_what_a_row_by_row_insert_writes(engine, monkeypatch):
    """The bulk path and the row insert it replaced leave the same text
    in every column over the whole window, plus a flag carrying the
    values a CSV could get wrong: infinity, 17 significant digits, a
    tiny exponent. One deliberate difference: the driver sends -0.0 as
    the SQL expression ``-0.0``, which Postgres evaluates to 0, while
    COPY keeps the sign the frame holds. No canonical value is -0.0."""
    edge = pd.DataFrame([
        {"date": date(2024, 1, 1), "store_id": 1, "rule_id": "revenue_band",
         "actual_value": 0.1 + 0.2, "expected_low": -0.0, "expected_high": 1e-300,
         "distance_from_band": 123456789.12345679, "severity_score": float("inf"),
         "severity_level": "critical"},
    ])
    flags = pd.concat([FLAGS, edge], ignore_index=True)
    snapshots = []
    for writer in (None, _insert_row_by_row):
        reset_database(engine)
        upgrade_database(engine.url.render_as_string(hide_password=False))
        if writer is not None:
            monkeypatch.setattr(grocery_load, "_copy_rows", writer)
        with engine.begin() as conn:
            run_id = conn.execute(text(
                "INSERT INTO ops.pipeline_runs (started_at, status) "
                "VALUES (now(), 'running') RETURNING run_id"
            )).scalar_one()
            grocery_load.replace_dates(
                conn, run_id, WINDOW_START, WINDOW_END, STORE, DEPARTMENT, flags,
            )
        snapshots.append({
            t: _rows_as_text(engine, t)
            for t in ("store_daily_metrics", "department_daily_metrics", "anomaly_flags")
        })
    copied, inserted = snapshots
    assert len(copied["store_daily_metrics"]) == len(STORE)
    assert len(copied["department_daily_metrics"]) == len(DEPARTMENT)
    assert len(copied["anomaly_flags"]) == len(flags)
    edge_row = "(2024-01-01,1,revenue_band,0.30000000000000004,{},1e-300,"
    edge_row += "123456789.12345679,Infinity,critical,1,{})".format(
        int((FLAGS["date"] == date(2024, 1, 1)).sum()),
    )
    assert edge_row.format("-0") in copied["anomaly_flags"]
    assert edge_row.format("0") in inserted["anomaly_flags"]
    for table in copied:
        same = [r for r in copied[table] if r != edge_row.format("-0")]
        other = [r for r in inserted[table] if r != edge_row.format("0")]
        assert same == other, table


def test_daily_runs_after_a_year_match_the_batch_through_both_lookbacks(engine, window_tree):
    """2024 in one batch, then 2025-01-01..2025-02-15 one day per
    transaction: every 2025 day has its yoy_comp row (364 days back) and a
    full 28-row z-score window in the database, and the result still
    equals the canonical files."""
    backfill(engine, window_tree, WINDOW_START, date(2024, 12, 31), macro_runner=_no_macro)
    outcome = run_daily(engine, window_tree, date(2025, 2, 15), macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    assert (outcome.date_from, outcome.date_to) == (date(2025, 1, 1), date(2025, 2, 15))
    assert_database_equals_canonical(engine, WINDOW_START, date(2025, 2, 15))
    rules = set(_table(
        engine, "anomaly_flags", ("date", "rule_id"), date(2025, 1, 1), date(2025, 2, 15),
    )["rule_id"])
    assert {"yoy_comp", "revenue_zscore_28d"} <= rules
    assert _scalar(
        engine, "SELECT count(DISTINCT load_id) FROM grocery.store_daily_metrics"
    ) == 2


def test_a_daily_load_reads_only_the_364_days_before_it(engine, window_tree, monkeypatch):
    """The history read stays the same size however long the database's
    history grows: older rows cannot change a flag."""
    backfill(engine, window_tree, WINDOW_START, date(2025, 3, 1), macro_runner=_no_macro)
    seen: list[pd.DataFrame] = []
    real = grocery_load.read_store_rows

    def spy(conn, before, since=None):
        rows = real(conn, before, since)
        seen.append(rows)
        return rows

    monkeypatch.setattr(grocery_load, "read_store_rows", spy)
    outcome = run_daily(engine, window_tree, date(2025, 3, 2), macro_runner=_no_macro)
    assert outcome.status == "succeeded"
    (history,) = seen
    assert min(history["date"]) == date(2025, 3, 2) - timedelta(days=364)
    assert max(history["date"]) == date(2025, 3, 1)
    assert_database_equals_canonical(engine, WINDOW_START, date(2025, 3, 2))


@pytest.mark.skipif(
    os.environ.get("ETL_FULL_DAILY_TEST") != "1",
    reason="set ETL_FULL_DAILY_TEST=1 to load all 731 days one at a time (several minutes)",
)
def test_every_day_of_the_window_loaded_one_at_a_time_equals_the_canonical_files(
    engine, window_tree,
):
    backfill(engine, window_tree, WINDOW_START, WINDOW_START, macro_runner=_no_macro)
    outcome = run_daily(engine, window_tree, WINDOW_END, macro_runner=_no_macro)
    assert outcome.status == "succeeded"
    assert _scalar(engine, "SELECT count(*) FROM grocery.anomaly_flags") == 476
    assert_database_equals_canonical(engine, WINDOW_START, WINDOW_END)


def test_reloading_a_date_changes_nothing_but_the_load_id(engine, window_tree):
    backfill(engine, window_tree, WINDOW_START, date(2024, 3, 31), macro_runner=_no_macro)
    columns = STORE_DAILY_METRICS_COLUMNS + ("line_no",)
    before = _table(engine, "store_daily_metrics", columns, WINDOW_START, date(2024, 3, 31))
    flags_before = _scalar(engine, "SELECT count(*) FROM grocery.anomaly_flags")

    outcome = backfill(
        engine, window_tree, date(2024, 3, 31), date(2024, 3, 31), macro_runner=_no_macro,
    )

    assert outcome.status == "succeeded"
    after = _table(engine, "store_daily_metrics", columns, WINDOW_START, date(2024, 3, 31))
    pd.testing.assert_frame_equal(before, after, check_exact=True)
    assert _scalar(engine, "SELECT count(*) FROM grocery.anomaly_flags") == flags_before
    assert _scalar(
        engine, "SELECT count(*) FROM grocery.department_daily_metrics WHERE date = :d",
        d=date(2024, 3, 31),
    ) == len(DEPARTMENT[DEPARTMENT["date"] == date(2024, 3, 31)])
    assert _scalar(
        engine, "SELECT min(load_id) FROM grocery.store_daily_metrics WHERE date = :d",
        d=date(2024, 3, 31),
    ) == outcome.run_id
    assert_database_equals_canonical(engine, WINDOW_START, date(2024, 3, 31))


def test_a_failure_part_way_through_a_date_rolls_the_date_back(
    engine, window_tree, monkeypatch,
):
    """Store and department rows are written, then the flag insert fails:
    the date keeps its earlier rows and the run is recorded as failed."""
    day = date(2024, 2, 1)
    first = backfill(engine, window_tree, WINDOW_START, day, macro_runner=_no_macro)
    original_copy = grocery_load._copy_rows

    def failing_copy(conn, table, df, columns, run_id):
        if columns == ANOMALY_FLAG_COLUMNS:
            raise grocery_load.DatabaseLoadError("simulated failure while writing flags")
        return original_copy(conn, table, df, columns, run_id)

    monkeypatch.setattr(grocery_load, "_copy_rows", failing_copy)
    outcome = backfill(engine, window_tree, day, day, macro_runner=_no_macro)

    assert outcome.status == "failed"
    assert "simulated failure" in (outcome.detail or "")
    run = _last_run(engine)
    assert run["status"] == "failed" and run["finished_at"] is not None
    assert _scalar(engine, "SELECT count(DISTINCT load_id) FROM grocery.store_daily_metrics") == 1
    assert _scalar(
        engine, "SELECT min(load_id) FROM grocery.department_daily_metrics WHERE date = :d",
        d=day,
    ) == first.run_id
    assert_database_equals_canonical(engine, WINDOW_START, day)


REJECTED_UNITS = "31337.5"


def test_a_value_the_database_rejects_fails_the_run_without_showing_the_value(
    engine, window_tree, monkeypatch, capfd,
):
    """COPY itself fails (an integer column gets a fraction): the command
    exits 1, the run row names the error class and SQLSTATE, the date
    keeps its earlier rows, and the rejected value appears nowhere,
    because Actions logs are public and the row is read by /health."""
    day = date(2024, 1, 6)
    first = backfill(engine, window_tree, WINDOW_START, day, macro_runner=_no_macro)
    real_csv = grocery_load.landing_csv

    def one_bad_cell(df, columns, run_id):
        payload = real_csv(df, columns, run_id)
        if "units_sold" not in columns:
            return payload
        lines = payload.split("\n")
        fields = lines[3].split(",")
        fields[columns.index("units_sold")] = REJECTED_UNITS
        lines[3] = ",".join(fields)
        return "\n".join(lines)

    monkeypatch.setattr(grocery_load, "landing_csv", one_bad_cell)
    monkeypatch.setenv("DATABASE_URL", engine.url.render_as_string(hide_password=False))
    monkeypatch.setenv("LOG_FORMAT", "json")
    capfd.readouterr()

    code = main([
        "backfill", "--sim-output-root", str(window_tree),
        "--start", day.isoformat(), "--end", day.isoformat(), "--trigger", "manual",
    ])

    out, err = capfd.readouterr()
    run = _last_run(engine)
    assert code == 1
    assert run["status"] == "failed" and run["trigger"] == "manual"
    assert run["detail"] == "DataError (InvalidTextRepresentation, SQLSTATE 22P02)"
    assert '"grocery_load_failed"' in out and '"22P02"' in out
    for shown in (out, err, run["detail"]):
        assert REJECTED_UNITS not in shown
        assert "COPY" not in shown
    assert _scalar(
        engine, "SELECT count(DISTINCT load_id) FROM grocery.department_daily_metrics",
    ) == 1
    assert _scalar(
        engine, "SELECT min(load_id) FROM grocery.store_daily_metrics WHERE date = :d", d=day,
    ) == first.run_id
    assert_database_equals_canonical(engine, WINDOW_START, day)


def test_run_daily_fills_every_missing_date_then_has_nothing_to_do(engine, window_tree):
    backfill(engine, window_tree, WINDOW_START, date(2024, 6, 30), macro_runner=_no_macro)
    assert pending_dates(engine, date(2024, 7, 5)) == date_range(
        date(2024, 7, 1), date(2024, 7, 5),
    )

    filled = run_daily(engine, window_tree, date(2024, 7, 5), macro_runner=_no_macro)
    again = run_daily(engine, window_tree, date(2024, 7, 5), macro_runner=_no_macro)

    assert (filled.date_from, filled.date_to, filled.counts.store) == (
        date(2024, 7, 1), date(2024, 7, 5), 40,
    )
    assert again.status == "succeeded" and again.counts.store == 0
    assert again.date_from is None and "up to date" in (again.detail or "")
    assert pending_dates(engine, date(2024, 7, 5)) == []
    assert_database_equals_canonical(engine, WINDOW_START, date(2024, 7, 5))


def _streets(engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT store_id, street, subdivision, region FROM grocery.dim_stores ORDER BY 1"
        ))]


def _blank_places(engine) -> None:
    """What revision 0005 left behind: street cleared, the new columns empty."""
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE grocery.dim_stores SET street = NULL, subdivision = NULL, region = NULL"
        ))


# The sim's init output for reference-8: what a run with no dates gets.
INIT_REFERENCE_8 = Path(__file__).resolve().parent / "fixtures" / "sim_init" / "reference-8"
DAY = date(2024, 1, 1)


def _database_holding(engine, tmp_path, chain_id: str) -> None:
    """One loaded date whose runs record ``chain_id``."""
    loaded = write_tree(tmp_path / "loaded", [DAY], chain_id=chain_id)
    assert backfill(engine, loaded, DAY, DAY, macro_runner=_no_macro).status == "succeeded"


def _init_copy(tmp_path, manifest: dict | None) -> Path:
    """The reference-8 init output with its manifest replaced (None: removed)."""
    root = tmp_path / "init"
    shutil.copytree(INIT_REFERENCE_8, root)
    if manifest is None:
        (root / "manifest.json").unlink()
    else:
        (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


def test_a_run_with_no_dates_to_load_still_refreshes_the_store_dimension(engine, tmp_path):
    """The store dimension follows the sim's current files on every run,
    not only on days a date is loaded: a migration that cleared a column,
    or a renamed store, is fixed by the next run. A run with no dates gets
    the sim's init output, whose manifest names the chain."""
    _database_holding(engine, tmp_path, "reference-8")
    expected = _streets(engine)
    _blank_places(engine)
    stores_before = _scalar(engine, "SELECT count(*) FROM grocery.store_daily_metrics")

    outcome = run_daily(engine, INIT_REFERENCE_8, DAY, macro_runner=_no_macro)

    assert outcome.status == "succeeded" and outcome.counts.store == 0
    assert _streets(engine) == expected
    assert expected[0] == (1, "Manchester Rd", "Kirkwood", "St. Louis County West")
    assert "dim_stores refreshed" in (outcome.detail or "")
    assert _last_run(engine)["chain_id"] == "reference-8"
    assert _scalar(engine, "SELECT count(*) FROM grocery.store_daily_metrics") == stores_before


def test_a_run_with_no_dates_refuses_another_chains_store_dimension(engine, tmp_path):
    """reference-8's init output on a database holding knot-shore would
    overwrite knot-shore's stores 1 to 8. It fails like a load of another
    chain, writes nothing, and the run records the chain it was given."""
    _database_holding(engine, tmp_path, "knot-shore")
    before = _streets(engine)

    outcome = run_daily(engine, INIT_REFERENCE_8, DAY, macro_runner=_no_macro)

    assert outcome.status == "failed"
    assert "another chain" in (outcome.detail or "")
    assert _streets(engine) == before
    assert _last_run(engine)["chain_id"] == "reference-8"


@pytest.mark.parametrize("manifest", [None, {"global_seed": 42}], ids=["none", "no-chain"])
def test_a_run_with_no_dates_does_not_refresh_from_output_that_names_no_chain(
    engine, tmp_path, manifest,
):
    """Without a chain the check that keeps two chains apart cannot run,
    so the store file is left alone. The run still succeeds and says why."""
    _database_holding(engine, tmp_path, "reference-8")
    _blank_places(engine)

    outcome = run_daily(engine, _init_copy(tmp_path, manifest), DAY, macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    assert "dim_stores not refreshed: the sim output names no chain" in (outcome.detail or "")
    assert _streets(engine)[0] == (1, None, None, None)
    assert _last_run(engine)["chain_id"] is None


def test_a_run_with_no_dates_and_no_store_file_says_the_dimension_was_not_refreshed(
    engine, tmp_path,
):
    _database_holding(engine, tmp_path, "reference-8")
    _blank_places(engine)
    empty = tmp_path / "empty"
    empty.mkdir()

    outcome = run_daily(engine, empty, DAY, macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    assert "dim_stores not refreshed" in (outcome.detail or "")
    assert _streets(engine)[0] == (1, None, None, None)


def test_run_daily_reads_only_its_own_dates_from_a_folder_holding_others(
    engine, tmp_path,
):
    """A sim run writes its anchor, the six days before it and the date a
    year earlier. run-daily loads only the missing business dates, takes
    history from the database, and is not upset by the other folders:
    here a year-ago folder, later dates, and a broken folder past --through."""
    root = write_tree(tmp_path / "output", date_range(WINDOW_START, date(2024, 1, 31)))
    canonical_tree.write_day(root, date(2025, 1, 10))
    for d in date_range(date(2024, 2, 1), date(2024, 2, 7)):
        canonical_tree.write_day(root, d)
    broken = root / "daily" / "2024" / "02" / "07" / "store_summary.csv"
    broken.write_text("garbage\n")
    backfill(engine, root, WINDOW_START, date(2024, 1, 31), macro_runner=_no_macro)
    # Remove the batch's own folders: history must come from the database.
    for d in date_range(date(2024, 1, 2), date(2024, 1, 31)):
        shutil.rmtree(root / "daily" / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}")

    outcome = run_daily(engine, root, date(2024, 2, 6), macro_runner=_no_macro)

    assert outcome.status == "succeeded"
    assert (outcome.date_from, outcome.date_to) == (date(2024, 2, 1), date(2024, 2, 6))
    assert _scalar(engine, "SELECT max(date) FROM grocery.store_daily_metrics") == date(2024, 2, 6)
    assert _scalar(
        engine, "SELECT count(*) FROM grocery.store_daily_metrics WHERE date > :d",
        d=date(2024, 2, 6),
    ) == 0
    assert_database_equals_canonical(engine, WINDOW_START, date(2024, 2, 6))


def test_run_daily_stops_at_a_missing_date_and_keeps_the_dates_before_it(engine, tmp_path):
    root = write_tree(tmp_path / "output", date_range(WINDOW_START, date(2024, 1, 12)))
    backfill(engine, root, WINDOW_START, date(2024, 1, 10), macro_runner=_no_macro)

    outcome = run_daily(engine, root, date(2024, 1, 14), macro_runner=_no_macro)

    assert outcome.status == "failed"
    assert (outcome.date_from, outcome.date_to) == (date(2024, 1, 11), date(2024, 1, 12))
    assert "stopped at 2024-01-13" in (outcome.detail or "")
    assert "no folder for a requested date" in (outcome.detail or "")
    assert _scalar(engine, "SELECT max(date) FROM grocery.store_daily_metrics") == date(
        2024, 1, 12,
    )


def test_run_daily_on_an_empty_database_is_refused(engine, window_tree):
    outcome = run_daily(engine, window_tree, date(2024, 1, 5), macro_runner=_no_macro)
    assert outcome.status == "failed"
    assert "load-canonical or backfill first" in (outcome.detail or "")


@pytest.mark.parametrize("start, end, message", [
    (date(2024, 1, 20), date(2024, 1, 21), "hole after the last loaded date"),
    (date(2023, 12, 31), date(2024, 1, 2), "starts before the first loaded date"),
])
def test_backfill_refuses_a_range_that_breaks_the_history(
    engine, window_tree, start, end, message,
):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 10), macro_runner=_no_macro)
    outcome = backfill(engine, window_tree, start, end, macro_runner=_no_macro)
    assert outcome.status == "failed" and message in (outcome.detail or "")


def test_macro_status_is_recorded_without_failing_the_grocery_load(engine, window_tree):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 5), macro_runner=_no_macro)
    outcome = run_daily(
        engine, window_tree, date(2024, 1, 6), with_macro=True, macro_runner=lambda: "failed",
    )
    assert outcome.status == "succeeded"
    assert _last_run(engine)["macro_status"] == "failed"


def test_the_trigger_is_recorded_on_the_run_row_and_in_run_finished(
    engine, window_tree, capsys, monkeypatch,
):
    """The run history says what started each run, and a run without a
    trigger leaves the column empty."""
    monkeypatch.setenv("LOG_FORMAT", "json")
    from src.observability import configure_logging

    configure_logging()
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 2), macro_runner=_no_macro)
    assert _last_run(engine)["trigger"] is None
    capsys.readouterr()
    run_daily(
        engine, window_tree, date(2024, 1, 3), trigger="cloud-scheduler",
        macro_runner=_no_macro,
    )
    assert _last_run(engine)["trigger"] == "cloud-scheduler"
    finished = [
        json.loads(line) for line in capsys.readouterr().out.splitlines()
        if '"run_finished"' in line
    ]
    assert finished and finished[-1]["trigger"] == "cloud-scheduler"


def test_cli_takes_the_trigger_from_the_argument_or_the_environment(
    engine, window_tree, monkeypatch,
):
    monkeypatch.setenv("DATABASE_URL", engine.url.render_as_string(hide_password=False))
    monkeypatch.setenv("KS_RUN_TRIGGER", "schedule")
    assert main([
        "backfill", "--sim-output-root", str(window_tree),
        "--start", "2024-01-01", "--end", "2024-01-02",
    ]) == 0
    assert _last_run(engine)["trigger"] == "schedule"
    assert main([
        "run-daily", "--sim-output-root", str(window_tree), "--through", "2024-01-03",
        "--trigger", "workflow_dispatch",
    ]) == 0
    assert _last_run(engine)["trigger"] == "workflow_dispatch"


def test_a_failed_run_keeps_its_trigger(engine, window_tree):
    """A failure is exactly when the trigger matters, so it is written
    when the run starts, not when it finishes."""
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 2), macro_runner=_no_macro)
    outcome = run_daily(
        engine, window_tree / "missing", date(2024, 1, 3), trigger="schedule",
        macro_runner=_no_macro,
    )
    assert outcome.status == "failed"
    assert _last_run(engine)["trigger"] == "schedule"


@pytest.mark.parametrize("trigger", ["Cloud Scheduler", "", "x" * 33])
def test_a_run_row_is_never_started_with_a_malformed_trigger(engine, trigger):
    """Every caller, not only the CLI, gets the column's rule before any
    SQL runs, so a bad name is a clear error rather than a check
    violation on the bookkeeping row."""
    with pytest.raises(ValueError, match="lower-case letters"):
        grocery_load.start_run(engine, trigger=trigger)
    assert _scalar(engine, "SELECT count(*) FROM ops.pipeline_runs") == 0


def test_cli_run_daily_exit_codes_and_pending_dates(engine, window_tree, monkeypatch, capsys):
    url = engine.url.render_as_string(hide_password=False)
    monkeypatch.setenv("DATABASE_URL", url)
    assert main(["pending-dates", "--through", "2024-01-03"]) == 1
    assert main([
        "backfill", "--sim-output-root", str(window_tree),
        "--start", "2024-01-01", "--end", "2024-01-02",
    ]) == 0
    capsys.readouterr()
    assert main(["pending-dates", "--through", "2024-01-05"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "start": "2024-01-03", "end": "2024-01-05", "days": 3,
    }
    assert main([
        "run-daily", "--sim-output-root", str(window_tree), "--through", "2024-01-05",
    ]) == 0
    assert main([
        "run-daily", "--sim-output-root", str(window_tree / "missing"),
        "--through", "2024-01-06",
    ]) == 1
    assert _last_run(engine)["status"] == "failed"


def test_yesterday_is_taken_in_america_chicago():
    from datetime import datetime, timezone

    # 03:00 UTC on 2026-12-02 is still 2026-12-01 in Chicago.
    assert yesterday_in_business_timezone(
        datetime(2026, 12, 2, 3, 0, tzinfo=timezone.utc),
    ) == date(2026, 11, 30)
    assert yesterday_in_business_timezone(
        datetime(2026, 12, 2, 7, 0, tzinfo=timezone.utc),
    ) == date(2026, 12, 1)


# --- Run bookkeeping when a run dies -----------------------------------------
# The API reports the latest ops.pipeline_runs row as "last run", so a row
# must never stay at running after its process has gone.


def test_an_interrupt_mid_run_closes_the_row_with_what_was_committed(
    engine, window_tree, monkeypatch,
):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 5), macro_runner=_no_macro)
    real_load = grocery_load.load_sim_range
    calls = []

    def load_then_interrupt(*args, **kwargs):
        calls.append(args[3])
        if len(calls) == 2:
            raise KeyboardInterrupt
        return real_load(*args, **kwargs)

    monkeypatch.setattr("src.grocery_cli.load_sim_range", load_then_interrupt)
    with pytest.raises(KeyboardInterrupt):
        run_daily(engine, window_tree, date(2024, 1, 9), macro_runner=_no_macro)

    run = _last_run(engine)
    assert run["status"] == "failed" and run["finished_at"] is not None
    assert "KeyboardInterrupt" in run["detail"]
    assert (run["business_date_from"], run["business_date_to"]) == (
        date(2024, 1, 6), date(2024, 1, 6),
    )
    assert run["rows_store"] == 8


def test_the_run_row_names_its_dates_and_chain_before_the_macro_refresh(engine, tmp_path):
    """The macro refresh can run for minutes after the grocery data is
    committed. If the process is killed meanwhile, the row is later
    closed as abandoned, so it must already say what was loaded and for
    which chain: the next load decides the database's chain from it."""
    tree = write_tree(tmp_path / "named", date_range(date(2024, 1, 1), date(2024, 1, 3)),
                      chain_id="reference-8")
    seen = {}

    def macro() -> str:
        seen.update(_last_run(engine))
        return "succeeded"

    backfill(engine, tree, date(2024, 1, 1), date(2024, 1, 3), with_macro=True,
             macro_runner=macro)
    assert seen["status"] == "running"
    assert (seen["business_date_from"], seen["business_date_to"]) == (
        date(2024, 1, 1), date(2024, 1, 3),
    )
    assert seen["chain_id"] == "reference-8"
    assert seen["rows_store"] == 24


def test_an_interrupt_during_the_macro_refresh_closes_the_row_as_failed(engine, tmp_path):
    tree = write_tree(tmp_path / "named", date_range(date(2024, 1, 1), date(2024, 1, 2)),
                      chain_id="reference-8")

    def interrupted() -> str:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        backfill(engine, tree, date(2024, 1, 1), date(2024, 1, 2), with_macro=True,
                 macro_runner=interrupted)

    run = _last_run(engine)
    assert run["status"] == "failed" and run["finished_at"] is not None
    assert "KeyboardInterrupt" in run["detail"] and "macro" in run["detail"]
    assert (run["business_date_from"], run["business_date_to"]) == (
        date(2024, 1, 1), date(2024, 1, 2),
    )
    assert run["chain_id"] == "reference-8"
    # The grocery dates are committed and the next run starts after them.
    assert pending_dates(engine, date(2024, 1, 3)) == [date(2024, 1, 3)]


def test_an_unexpected_error_closes_the_row_and_is_raised(engine, window_tree, tmp_path):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 2), macro_runner=_no_macro)
    with pytest.raises(FileNotFoundError):
        run_daily(
            engine, window_tree, date(2024, 1, 3),
            rules_path=tmp_path / "missing.yaml", macro_runner=_no_macro,
        )
    run = _last_run(engine)
    assert run["status"] == "failed" and "FileNotFoundError" in run["detail"]


def test_a_row_left_running_by_a_dead_process_is_closed_as_abandoned(engine, window_tree):
    with engine.begin() as conn:
        dead = conn.execute(text(
            "INSERT INTO ops.pipeline_runs (started_at, status) "
            "VALUES (now() - interval '1 hour', 'running') RETURNING run_id"
        )).scalar_one()

    outcome = backfill(engine, window_tree, WINDOW_START, date(2024, 1, 2), macro_runner=_no_macro)

    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT status, detail, finished_at FROM ops.pipeline_runs WHERE run_id = :r"
        ), {"r": dead}).one()
    assert (row[0], row[1]) == ("failed", "abandoned") and row[2] is not None
    assert outcome.status == "succeeded"


def test_a_second_run_while_one_is_live_is_refused_and_touches_nothing(engine, window_tree):
    """A live run holds a session lock; a second run must not start, and
    must not close the live run's row as abandoned."""
    with engine.connect() as holder:
        holder.execute(text("SELECT pg_advisory_lock(:k)"), {"k": grocery_load.RUN_LOCK_KEY})
        live = holder.execute(text(
            "INSERT INTO ops.pipeline_runs (started_at, status) "
            "VALUES (now(), 'running') RETURNING run_id"
        )).scalar_one()
        holder.commit()
        with pytest.raises(grocery_load.RunInProgressError):
            backfill(engine, window_tree, WINDOW_START, date(2024, 1, 2), macro_runner=_no_macro)
        holder.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": grocery_load.RUN_LOCK_KEY})
        holder.commit()
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT run_id, status FROM ops.pipeline_runs")).fetchall()
    assert rows == [(live, "running")]


def test_cli_exits_1_when_another_run_is_live(engine, window_tree, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", engine.url.render_as_string(hide_password=False))
    with engine.connect() as holder:
        holder.execute(text("SELECT pg_advisory_lock(:k)"), {"k": grocery_load.RUN_LOCK_KEY})
        code = main([
            "backfill", "--sim-output-root", str(window_tree),
            "--start", "2024-01-01", "--end", "2024-01-01",
        ])
        holder.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": grocery_load.RUN_LOCK_KEY})
    assert code == 1


# --- Database errors in logs and in the run row --------------------------------
# A driver error's text names the host and role and can carry kilobytes of
# SQL and parameters. Logs and ops.pipeline_runs.detail get the error class
# and SQLSTATE instead.


def test_a_dropped_connection_mid_load_is_recorded_without_sql_or_host(
    engine, window_tree, monkeypatch, capsys,
):
    backfill(engine, window_tree, WINDOW_START, date(2024, 1, 2), macro_runner=_no_macro)
    real_replace = grocery_load.replace_dates

    def drop_connection(conn, *args, **kwargs):
        conn.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
        return real_replace(conn, *args, **kwargs)

    monkeypatch.setattr(grocery_load, "replace_dates", drop_connection)
    monkeypatch.setenv("LOG_FORMAT", "json")
    from src.observability import configure_logging

    configure_logging()
    outcome = run_daily(engine, window_tree, date(2024, 1, 3), macro_runner=_no_macro)

    assert outcome.status == "failed"
    detail = _last_run(engine)["detail"]
    logs = capsys.readouterr().out
    for text_ in (detail, logs):
        assert "SELECT" not in text_ and "INSERT" not in text_
        assert "localhost" not in text_ and 'user "' not in text_
    assert "OperationalError" in detail and len(detail) <= grocery_load.DETAIL_MAX_CHARS
    assert "sqlstate" in logs


def test_a_bad_host_is_reported_without_the_host_or_the_role(monkeypatch, capsys):
    monkeypatch.setenv(
        "DATABASE_URL", "postgresql://secret_role:pw@no-such-host.invalid:5432/app_db",
    )
    monkeypatch.setenv("LOG_FORMAT", "json")
    assert main(["pending-dates"]) == 1
    assert main(["run-daily", "--sim-output-root", "x", "--through", "2026-01-01"]) == 1
    out = capsys.readouterr().out
    assert "OperationalError" in out
    for leaked in ("secret_role", "no-such-host", "app_db", "pw@"):
        assert leaked not in out
