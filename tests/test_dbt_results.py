"""Reading a dbt build's run_results.json for ``python -m src.dbt_results``.

The fixture is a real build of this warehouse (dbt 1.12.7) stopped by a
failing test: ``assert_store_sales_match_canonical_totals`` failed after
store sales were raised, so the serving marts downstream of it and their
tests were skipped. The manifest fixture keeps only its test nodes.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from src import dbt_results
from src.dbt_results import ResultsFileError, parse_results, read_build

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "dbt"
RESULTS = FIXTURES / "run_results_failed_build.json"
MANIFEST = FIXTURES / "manifest_tests.json"
FINISHED = datetime(2026, 12, 19, 15, 27, 24, 377209, tzinfo=timezone.utc)


def _results() -> dict:
    return json.loads(RESULTS.read_text(encoding="utf-8"))


def test_a_build_stopped_by_a_failing_test_is_read_as_failed():
    build = read_build(RESULTS, MANIFEST)
    assert build.status == "failed"
    assert build.test_counts == {"pass": 73, "warn": 0, "fail": 1, "error": 0, "skipped": 5}
    assert dict(build.models) == {"ok": 12, "skipped": 2}
    assert build.dbt_version == "1.12.7"
    assert build.finished_at == FINISHED
    assert build.started_at < build.finished_at
    [failed] = [t for t in build.tests if t.status == "fail"]
    assert (failed.test_id, failed.test_name, failed.model, failed.failures) == (
        "assert_store_sales_match_canonical_totals",
        "assert_store_sales_match_canonical_totals",
        None,
        1,
    )


def test_generic_tests_name_their_model_from_the_manifest():
    with_manifest = {t.test_id: t for t in read_build(RESULTS, MANIFEST).tests}
    without = {t.test_id: t for t in read_build(RESULTS).tests}
    prefix = "accepted_values_dashboard_summary_section"
    generic = [i for i in with_manifest if i.startswith(prefix)]
    assert generic, "the fixture has the dashboard_summary section test"
    assert with_manifest[generic[0]].model == "dashboard_summary"
    assert without[generic[0]].model is None
    assert without[generic[0]].test_name == with_manifest[generic[0]].test_name


def test_a_build_with_only_passing_tests_succeeds():
    body = _results()
    for entry in body["results"]:
        if entry["status"] in ("fail", "skipped"):
            entry["status"] = "pass" if entry["unique_id"].startswith("test.") else "success"
    build = parse_results(body)
    assert build.status == "succeeded"
    assert build.test_counts["fail"] == 0
    assert dict(build.models) == {"ok": 14}


def test_a_warning_alone_does_not_fail_the_build():
    body = _results()
    for entry in body["results"]:
        if entry["status"] == "fail":
            entry["status"] = "warn"
        elif entry["status"] == "skipped":
            entry["status"] = "pass" if entry["unique_id"].startswith("test.") else "success"
    build = parse_results(body)
    assert build.status == "succeeded"
    assert build.test_counts["warn"] == 1


def test_a_missing_results_file_is_not_recorded(tmp_path):
    with pytest.raises(ResultsFileError, match="no results file"):
        read_build(tmp_path / "run_results.json")


def test_an_unreadable_results_file_is_not_recorded(tmp_path):
    folder = tmp_path / "run_results.json"
    folder.mkdir()
    with pytest.raises(ResultsFileError, match="cannot read the results file"):
        read_build(folder)


def _permissions_apply() -> bool:
    """chmod 0 stops reading for an ordinary user on POSIX, not for root
    and not on Windows."""
    return sys.platform != "win32" and hasattr(os, "geteuid") and os.geteuid() != 0


@pytest.mark.skipif(not _permissions_apply(), reason="file permissions do not stop root or Windows")
def test_a_results_file_without_read_permission_is_not_recorded(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(RESULTS.read_text(encoding="utf-8"), encoding="utf-8")
    path.chmod(0)
    try:
        with pytest.raises(ResultsFileError, match="cannot read the results file"):
            read_build(path)
    finally:
        path.chmod(0o600)


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        ("{not json", "not valid JSON"),
        ("[]", "not a JSON object"),
        ('{"metadata": {}, "results": []}', "wrong schema"),
        ('{"results": []}', "no metadata or results"),
        ("", "not valid JSON"),
    ],
)
def test_a_damaged_results_file_is_not_recorded(tmp_path, content, reason):
    path = tmp_path / "run_results.json"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(ResultsFileError, match=reason):
        read_build(path)


def test_a_test_status_dbt_does_not_document_is_refused():
    body = _results()
    first_test = next(e for e in body["results"] if e["unique_id"].startswith("test."))
    first_test["status"] = "runtime error"
    with pytest.raises(ResultsFileError, match="status 'runtime error'"):
        parse_results(body)


def test_a_results_file_from_an_earlier_build_is_refused():
    with pytest.raises(ResultsFileError, match="from an earlier build"):
        read_build(RESULTS, not_before=FINISHED + timedelta(seconds=1))
    assert read_build(RESULTS, not_before=FINISHED - timedelta(minutes=5)).status == "failed"


def test_a_manifest_that_cannot_be_read_only_costs_the_models(tmp_path):
    build = read_build(RESULTS, tmp_path / "missing_manifest.json")
    assert build.status == "failed"
    assert all(t.model is None for t in build.tests)


def test_the_command_exits_1_without_touching_the_database_when_the_file_is_missing(
    tmp_path, monkeypatch, capsys,
):
    monkeypatch.setenv("DATABASE_URL", "postgresql://nobody@127.0.0.1:1/none")
    monkeypatch.setattr(dbt_results, "create_db_engine", lambda url: pytest.fail("no database"))
    assert dbt_results.main(["record", "--results", str(tmp_path / "run_results.json")]) == 1
    assert "dbt_results_not_recorded" in capsys.readouterr().out


def test_the_command_takes_a_not_before_time_with_a_zone_only(tmp_path):
    with pytest.raises(SystemExit) as exc:
        dbt_results.main(
            ["record", "--results", str(RESULTS), "--not-before", "2026-12-19T04:00:00"]
        )
    assert exc.value.code == 2
