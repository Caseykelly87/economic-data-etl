"""Data quality rules in src.sim_validate, exercised through sim_cli.

Each test copies the happy fixture tree into a temp dir, breaks it in
one specific way, and asserts that the run stops with exit code 1, that
the error names the rule and the file, and that nothing was written.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from src import sim_cli, sim_ingest, sim_validate
from src.exceptions import DataQualityError, ReconciliationError


@pytest.fixture(autouse=True)
def _json_logs(monkeypatch):
    """Pin the renderer so every log line is one JSON object, whatever the
    terminal or platform; the tests below parse it instead of matching text."""
    monkeypatch.setenv("LOG_FORMAT", "json")


@pytest.fixture
def sim_tree(tmp_path, sim_happy_root) -> Path:
    root = tmp_path / "sim_output"
    shutil.copytree(sim_happy_root, root)
    return root


def _summary(root: Path, day: str) -> Path:
    return root / "daily" / "2024" / "06" / day / "store_summary.csv"


def _departments(root: Path, day: str) -> Path:
    return root / "daily" / "2024" / "06" / day / "department_sales.csv"


def _replace_in_file(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text, f"fixture text {old!r} not found in {path}"
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


def _drop_line(path: Path, startswith: str) -> None:
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    kept = [line for line in lines if not line.startswith(startswith)]
    assert len(kept) == len(lines) - 1
    path.write_text("".join(kept), encoding="utf-8")


def _run_cli(root: Path, out: Path) -> int:
    return sim_cli.main(["--input-root", str(root), "--output-dir", str(out)])


def _events(capsys) -> list[dict]:
    """Parse the captured stdout into log events, one JSON object per line."""
    lines = capsys.readouterr().out.splitlines()
    return [json.loads(line) for line in lines if line.startswith("{")]


def _failure(capsys) -> dict:
    """The single sim_ingestion_failed event of a run that exited 1."""
    failures = [e for e in _events(capsys) if e["event"] == "sim_ingestion_failed"]
    assert len(failures) == 1
    return failures[0]


def _ends_with(path: str, *tail: str) -> bool:
    """True when ``path`` ends with these path components.

    Path splits on whichever separator the platform uses, so the check
    does not depend on how the logged string spells its slashes or on
    how a JSON or repr renderer escaped them.
    """
    return Path(path).parts[-len(tail):] == tail


def _assert_failed_cleanly(root: Path, out: Path, capsys, rule: str, *path_tail: str):
    assert _run_cli(root, out) == 1
    failure = _failure(capsys)
    assert failure["rule"] == rule
    assert _ends_with(failure["path"], *path_tail), failure["path"]
    assert not out.exists() or not any(out.iterdir())


# ---------------------------------------------------------------------------
# row_count_matches_source
# ---------------------------------------------------------------------------


def test_count_data_lines_ignores_header_and_blank_lines(tmp_path):
    csv_path = tmp_path / "x.csv"
    csv_path.write_text("a,b\n1,2\n\n3,4\n", encoding="utf-8")
    assert sim_validate.count_data_lines(csv_path) == 2


def test_happy_tree_passes_every_rule(sim_tree, tmp_path):
    assert _run_cli(sim_tree, tmp_path / "out") == 0


def test_file_in_a_misnamed_date_folder_fails_row_count(sim_tree, tmp_path, capsys):
    # The walker only matches daily/YYYY/MM/DD. A folder named 2024/6/18
    # is skipped by the walker but still found by the independent count.
    stray = sim_tree / "daily" / "2024" / "6" / "18"
    stray.mkdir(parents=True)
    shutil.copy(_summary(sim_tree, "17"), stray / "store_summary.csv")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "row_count_matches_source", "2024", "6", "18", "store_summary.csv",
    )


def test_rows_lost_by_the_parser_fail_row_count(sim_tree):
    records = list(sim_ingest.load_store_summaries(sim_tree))
    target = str(_summary(sim_tree, "16"))
    dropped_one = [r for r in records if r.source_path != target] + [
        r for r in records if r.source_path == target
    ][1:]
    with pytest.raises(ReconciliationError) as excinfo:
        sim_validate.check_row_counts(dropped_one, sim_tree, "store_summary.csv")
    assert excinfo.value.context["rule"] == "row_count_matches_source"
    assert excinfo.value.context["path"] == target
    assert excinfo.value.context["source_data_lines"] == 8
    assert excinfo.value.context["rows_loaded"] == 7


# ---------------------------------------------------------------------------
# date_matches_folder
# ---------------------------------------------------------------------------


def test_row_dated_differently_from_its_folder_fails(sim_tree, tmp_path, capsys):
    _replace_in_file(_summary(sim_tree, "16"), "2024-06-16,3,", "2024-06-19,3,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "date_matches_folder", "06", "16", "store_summary.csv",
    )


def test_department_row_dated_differently_from_its_folder_fails(sim_tree):
    _replace_in_file(_departments(sim_tree, "15"), "2024-06-15,1,1,", "2024-06-14,1,1,")
    records = list(sim_ingest.load_department_sales(sim_tree))
    with pytest.raises(DataQualityError) as excinfo:
        sim_validate.validate_department_sales(
            records, sim_tree, list(sim_ingest.load_store_summaries(sim_tree)),
        )
    assert excinfo.value.context["rule"] == "date_matches_folder"
    assert excinfo.value.context["path"] == str(_departments(sim_tree, "15"))


def test_folder_that_is_not_a_real_date_fails(sim_tree, tmp_path, capsys):
    bad = sim_tree / "daily" / "2024" / "02" / "30"
    bad.mkdir(parents=True)
    (bad / "store_summary.csv").write_text(
        "date_key,store_id,net_sales_total,transactions_total,labor_cost_pct\n",
        encoding="utf-8",
    )
    (bad / "department_sales.csv").write_text(
        "date_key,store_id,department_id,net_sales,transactions,units_sold,"
        "gross_margin_pct\n",
        encoding="utf-8",
    )
    # An empty file in a bad folder has no rows to misdate, so add one.
    with (bad / "store_summary.csv").open("a", encoding="utf-8") as f:
        f.write("2024-03-01,1,1000.00,10,0.10\n")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "date_matches_folder", "02", "30", "store_summary.csv",
    )


# ---------------------------------------------------------------------------
# unique_store_day
# ---------------------------------------------------------------------------


def test_duplicate_store_day_fails(sim_tree, tmp_path, capsys):
    path = _summary(sim_tree, "16")
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    path.write_text("".join(lines + [lines[2]]), encoding="utf-8")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "unique_store_day", "06", "16", "store_summary.csv",
    )


def test_duplicate_department_rows_are_kept_and_reported(sim_tree, tmp_path, capsys):
    # The sim injects duplicate department rows on purpose (duplicate_row)
    # and detection reports them, so ingest keeps them, but it names the
    # file in a warning so the duplicate key is never a surprise downstream.
    path = _departments(sim_tree, "16")
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    path.write_text("".join(lines + [lines[1]]), encoding="utf-8")
    out = tmp_path / "out"
    assert _run_cli(sim_tree, out) == 0
    warnings = [e for e in _events(capsys) if e["event"] == "duplicate_department_rows"]
    assert len(warnings) == 1
    assert warnings[0]["level"] == "warning"
    assert warnings[0]["count"] == 1
    assert len(warnings[0]["files"]) == 1
    assert _ends_with(warnings[0]["files"][0], "06", "16", "department_sales.csv")

    import pandas as pd
    dept = pd.read_parquet(out / sim_cli.DEPARTMENT_OUTPUT_FILENAME)
    assert dept.duplicated().sum() == 1


def test_find_duplicate_department_keys_names_each_repeat(sim_tree):
    path = _departments(sim_tree, "17")
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    path.write_text("".join(lines + [lines[1], lines[1]]), encoding="utf-8")
    records = list(sim_ingest.load_department_sales(sim_tree))
    found = sim_validate.find_duplicate_department_keys(records)
    assert found == [
        {"path": str(path), "date": "2024-06-17", "store_id": 1, "department_id": 1},
    ] * 2


# ---------------------------------------------------------------------------
# store_days_follow_open_dates
# ---------------------------------------------------------------------------

RULE = "store_days_follow_open_dates"


def _drop_store_day(root: Path, day: str, store_id: int) -> None:
    """Remove a store-day from both the store and the department file."""
    _drop_line(_summary(root, day), f"2024-06-{day},{store_id},")
    dept = _departments(root, day)
    lines = dept.read_text(encoding="utf-8").splitlines(keepends=True)
    dept.write_text(
        "".join(line for line in lines if not line.startswith(f"2024-06-{day},{store_id},")),
        encoding="utf-8",
    )


def _set_store_dates(root: Path, store_id: int, open_date: str, close_date: str = "") -> None:
    """Give one store of the fixture's dimension other open and close dates."""
    import pandas as pd

    path = root / "dimensions" / "dim_stores.csv"
    dim = pd.read_csv(path, dtype=str, keep_default_na=False)
    if "close_date" not in dim.columns:
        dim["close_date"] = ""
    row = dim["store_id"] == str(store_id)
    dim.loc[row, "open_date"] = open_date
    dim.loc[row, "close_date"] = close_date
    dim.to_csv(path, index=False)


def test_store_missing_a_day_inside_its_range_fails(sim_tree, tmp_path, capsys):
    _drop_store_day(sim_tree, "16", 5)
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert "2024-06-16" in failure["error"]
    assert _ends_with(failure["path"], "06", "16", "store_summary.csv")


def test_an_open_store_missing_the_first_day_fails(sim_tree, tmp_path, capsys):
    # Store 8 opened years before the window, so a first row a day late
    # is missing data, not a late opening.
    _drop_store_day(sim_tree, "15", 8)
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert "2024-06-15" in failure["error"]


def test_store_missing_the_last_day_fails(sim_tree, tmp_path, capsys):
    _drop_store_day(sim_tree, "17", 3)
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert _ends_with(failure["path"], "06", "17", "store_summary.csv")


def test_an_open_store_absent_from_every_file_fails(sim_tree, tmp_path, capsys):
    for day in ("15", "16", "17"):
        _drop_store_day(sim_tree, day, 8)
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert "store_id=8" in failure["error"] or "'store_id': 8" in failure["error"]


def test_a_store_that_opens_inside_the_window_has_rows_from_its_open_date(sim_tree, tmp_path):
    _set_store_dates(sim_tree, 8, "2024-06-16")
    _drop_store_day(sim_tree, "15", 8)
    assert _run_cli(sim_tree, tmp_path / "out") == 0


def test_a_store_not_open_yet_needs_no_rows(sim_tree, tmp_path):
    _set_store_dates(sim_tree, 8, "2024-07-01")
    for day in ("15", "16", "17"):
        _drop_store_day(sim_tree, day, 8)
    assert _run_cli(sim_tree, tmp_path / "out") == 0


def test_a_store_that_closed_has_no_rows_from_its_close_date(sim_tree, tmp_path):
    _set_store_dates(sim_tree, 2, "2011-08-22", close_date="2024-06-17")
    _drop_store_day(sim_tree, "17", 2)
    assert _run_cli(sim_tree, tmp_path / "out") == 0


def test_a_row_before_the_store_opens_fails(sim_tree, tmp_path, capsys):
    _set_store_dates(sim_tree, 8, "2024-06-16")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert "before" in failure["error"] and "2024-06-15" in failure["error"]
    assert _ends_with(failure["path"], "06", "15", "store_summary.csv")


def test_a_row_on_the_close_date_fails(sim_tree, tmp_path, capsys):
    _set_store_dates(sim_tree, 2, "2011-08-22", close_date="2024-06-17")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert "2024-06-17" in failure["error"]


def test_a_store_that_opens_inside_the_window_but_skips_its_first_day_fails(
    sim_tree, tmp_path, capsys,
):
    _set_store_dates(sim_tree, 8, "2024-06-16")
    _drop_store_day(sim_tree, "15", 8)
    _drop_store_day(sim_tree, "16", 8)
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == RULE
    assert "2024-06-16" in failure["error"]


# ---------------------------------------------------------------------------
# department_store_days_match_summary
# ---------------------------------------------------------------------------


def test_store_day_with_no_department_rows_fails(sim_tree, tmp_path, capsys):
    """Every department row for store 5 on 06-16 gone: not a missing
    department (an anomaly to detect) but a missing store-day of
    department data, which is a broken input."""
    dept = _departments(sim_tree, "16")
    lines = dept.read_text(encoding="utf-8").splitlines(keepends=True)
    dept.write_text(
        "".join(line for line in lines if not line.startswith("2024-06-16,5,")),
        encoding="utf-8",
    )
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == "department_store_days_match_summary"
    assert _ends_with(failure["path"], "06", "16", "department_sales.csv")


def test_department_rows_for_a_store_day_with_no_summary_row_fail(
    sim_tree, tmp_path, capsys,
):
    dept = _departments(sim_tree, "17")
    with dept.open("a", encoding="utf-8") as f:
        f.write("2024-06-17,9,1,1000.00,0.00,1000.00,650.00,350.00,0.35,20,50,50.00,0.0,False\n")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    failure = _failure(capsys)
    assert failure["rule"] == "department_store_days_match_summary"
    assert _ends_with(failure["path"], "06", "17", "department_sales.csv")


def test_one_missing_department_is_left_for_detection(sim_tree, tmp_path):
    """A store-day that still has some department rows passes ingest; the
    missing department is department_coverage's job."""
    _drop_line(_departments(sim_tree, "16"), "2024-06-16,5,2,")
    assert _run_cli(sim_tree, tmp_path / "out") == 0


# ---------------------------------------------------------------------------
# non_negative_sales_and_counts
# ---------------------------------------------------------------------------


def test_negative_store_sales_fails(sim_tree, tmp_path, capsys):
    _replace_in_file(_summary(sim_tree, "15"), ",87400.00,", ",-87400.00,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "non_negative_sales_and_counts", "06", "15", "store_summary.csv",
    )


def test_missing_store_sales_value_fails(sim_tree, tmp_path, capsys):
    _replace_in_file(_summary(sim_tree, "15"), ",87400.00,", ",nan,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "non_negative_sales_and_counts", "store_summary.csv",
    )


def test_infinite_store_sales_value_fails(sim_tree, tmp_path, capsys):
    _replace_in_file(_summary(sim_tree, "15"), ",87400.00,", ",inf,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "non_negative_sales_and_counts", "06", "15", "store_summary.csv",
    )


def test_negative_department_units_fail(sim_tree, tmp_path, capsys):
    _replace_in_file(_departments(sim_tree, "17"), ",210,525,", ",210,-525,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "non_negative_sales_and_counts", "06", "17", "department_sales.csv",
    )


def test_negative_department_net_sales_is_left_for_detection(sim_tree, tmp_path):
    # An injected integrity breach can push a small department's net
    # sales below zero. That is a detection finding, not an ingest error.
    _replace_in_file(_departments(sim_tree, "17"), ",10500.00,0.00,10500.00,",
                     ",10500.00,0.00,-10.00,")
    assert _run_cli(sim_tree, tmp_path / "out") == 0


# ---------------------------------------------------------------------------
# Failure leaves earlier outputs untouched
# ---------------------------------------------------------------------------


def test_failed_run_leaves_previous_outputs_byte_identical(sim_tree, tmp_path):
    out = tmp_path / "out"
    assert _run_cli(sim_tree, out) == 0
    before = {p.name: p.read_bytes() for p in out.iterdir()}

    # Store grain still passes; the department grain fails, which is
    # after the point where the store parquet used to be written.
    stray = sim_tree / "daily" / "2024" / "6" / "18"
    stray.mkdir(parents=True)
    shutil.copy(_departments(sim_tree, "17"), stray / "department_sales.csv")
    assert _run_cli(sim_tree, out) == 1

    after = {p.name: p.read_bytes() for p in out.iterdir()}
    assert after == before
