"""Recording a dbt build in ``ops.dbt_builds`` and ``ops.dbt_test_results``
against a real PostgreSQL (migration 0007)."""

from __future__ import annotations

import copy
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src import dbt_results
from src.db import create_db_engine
from src.dbt_results import NotMigratedError, parse_results, read_build, record_build
from src.grocery_cli import load_canonical_files
from src.migrate import downgrade_database, upgrade_database
from tests.postgres_support import reset_database, url_or_skip

pytestmark = pytest.mark.postgres

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "dbt"
RESULTS = FIXTURES / "run_results_failed_build.json"
MANIFEST = FIXTURES / "manifest_tests.json"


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


def _rows(engine, sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).mappings().all()


def _build_from(body: dict, *, finished: datetime | None = None, invocation: str | None = None):
    body = copy.deepcopy(body)
    body["metadata"]["invocation_id"] = invocation or str(uuid.uuid4())
    if finished is not None:
        body["metadata"]["generated_at"] = finished.isoformat()
        body["metadata"]["invocation_started_at"] = (finished - timedelta(seconds=3)).isoformat()
    return parse_results(body)


def test_a_failed_build_is_recorded_with_every_test(engine):
    run_id = load_canonical_files(engine, macro_runner=_no_macro).run_id
    build = read_build(RESULTS, MANIFEST)
    outcome = record_build(engine, build)
    assert outcome.build_id is not None and not outcome.already_recorded

    [row] = _rows(engine, "SELECT * FROM ops.dbt_builds")
    assert row["status"] == "failed"
    assert row["load_id"] == run_id
    assert (row["tests_pass"], row["tests_fail"], row["tests_skipped"]) == (73, 1, 5)
    assert (row["models_ok"], row["models_error"], row["models_skipped"]) == (12, 0, 2)
    assert str(row["invocation_id"]) == build.invocation_id

    tests = _rows(engine, "SELECT * FROM ops.dbt_test_results ORDER BY test_id")
    assert len(tests) == 79
    [failed] = [t for t in tests if t["status"] == "fail"]
    assert failed["test_name"] == "assert_store_sales_match_canonical_totals"
    assert failed["failures"] == 1
    assert {t["model"] for t in tests if t["status"] == "skipped"} >= {"dashboard_summary"}


def test_the_same_build_is_recorded_once(engine):
    build = read_build(RESULTS, MANIFEST)
    assert not record_build(engine, build).already_recorded
    assert record_build(engine, build).already_recorded
    assert _rows(engine, "SELECT count(*) AS n FROM ops.dbt_builds")[0]["n"] == 1
    assert _rows(engine, "SELECT count(*) AS n FROM ops.dbt_test_results")[0]["n"] == 79


def test_the_load_id_given_is_kept(engine):
    run_id = load_canonical_files(engine, macro_runner=_no_macro).run_id
    record_build(engine, read_build(RESULTS), load_id=run_id)
    assert _rows(engine, "SELECT load_id FROM ops.dbt_builds")[0]["load_id"] == run_id
    with pytest.raises(IntegrityError):
        record_build(engine, _build_from(json.loads(RESULTS.read_text())), load_id=run_id + 99)


def test_test_rows_older_than_90_days_are_pruned_and_build_rows_kept(engine):
    body = json.loads(RESULTS.read_text(encoding="utf-8"))
    now = datetime.now(timezone.utc)
    pruned = [
        record_build(engine, _build_from(body, finished=now - timedelta(days=age))).pruned
        for age in (91, 89, 0)
    ]
    # Each record prunes in its own transaction, so the 91-day-old build's
    # test rows go as soon as it is written; the later ones find none.
    assert pruned == [79, 0, 0]
    assert _rows(engine, "SELECT count(*) AS n FROM ops.dbt_builds")[0]["n"] == 3
    per_build = _rows(
        engine,
        "SELECT b.finished_at, count(t.test_id) AS n FROM ops.dbt_builds b "
        "LEFT JOIN ops.dbt_test_results t USING (build_id) GROUP BY 1 ORDER BY 1",
    )
    assert [r["n"] for r in per_build] == [0, 79, 79]


def test_nothing_is_recorded_before_migration_0007(engine):
    downgrade_database(engine.url.render_as_string(hide_password=False), "0006")
    with pytest.raises(NotMigratedError, match="revision 0007"):
        record_build(engine, read_build(RESULTS))


def test_the_command_records_and_reports_why_it_did_not(engine, monkeypatch, capsys):
    monkeypatch.setenv("DATABASE_URL", engine.url.render_as_string(hide_password=False))
    assert dbt_results.main(["record", "--results", str(RESULTS), "--manifest", str(MANIFEST)]) == 0
    assert "dbt_results_recorded" in capsys.readouterr().out
    assert dbt_results.main(["record", "--results", str(RESULTS)]) == 0
    assert "dbt_results_already_recorded" in capsys.readouterr().out

    downgrade_database(engine.url.render_as_string(hide_password=False), "0006")
    assert dbt_results.main(["record", "--results", str(RESULTS)]) == 1
    out = capsys.readouterr().out
    assert "dbt_results_not_recorded" in out and "revision 0007" in out


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("status", "'broken'"), ("test_name", "'drop table; --'"), ("model", "'a b'"),
        ("failures", "-1"),
    ],
)
def test_the_checks_hold_test_rows_to_plain_values(engine, column, value):
    record_build(engine, read_build(RESULTS))
    with pytest.raises(IntegrityError):
        with engine.begin() as conn:
            conn.execute(text(f"UPDATE ops.dbt_test_results SET {column} = {value}"))
