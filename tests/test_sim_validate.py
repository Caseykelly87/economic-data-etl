"""Data quality rules in src.sim_validate, exercised through sim_cli.

Each test copies the happy fixture tree into a temp dir, breaks it in
one specific way, and asserts that the run stops with exit code 1, that
the error names the rule and the file, and that nothing was written.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from src import sim_cli, sim_ingest, sim_validate
from src.exceptions import DataQualityError, ReconciliationError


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


def _assert_failed_cleanly(root: Path, out: Path, capsys, rule: str, path_part: str):
    assert _run_cli(root, out) == 1
    logged = capsys.readouterr().out
    assert rule in logged
    assert path_part in logged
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
        "row_count_matches_source", str(Path("2024") / "6" / "18"),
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
        "date_matches_folder", str(Path("06") / "16" / "store_summary.csv"),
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
        "date_matches_folder", str(Path("02") / "30"),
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
        "unique_store_day", str(Path("06") / "16" / "store_summary.csv"),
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
    logged = capsys.readouterr().out
    assert "duplicate_department_rows" in logged
    assert str(Path("06") / "16" / "department_sales.csv") in logged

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
# no_date_gaps
# ---------------------------------------------------------------------------


def test_store_missing_a_day_inside_its_range_fails(sim_tree, tmp_path, capsys):
    _drop_line(_summary(sim_tree, "16"), "2024-06-16,5,")
    # Keep the department file consistent so only the gap rule can fire.
    dept = _departments(sim_tree, "16")
    lines = dept.read_text(encoding="utf-8").splitlines(keepends=True)
    dept.write_text(
        "".join(line for line in lines if not line.startswith("2024-06-16,5,")),
        encoding="utf-8",
    )
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    logged = capsys.readouterr().out
    assert "no_date_gaps" in logged
    assert "2024-06-16" in logged
    assert str(Path("06") / "16" / "store_summary.csv") in logged


def test_store_missing_the_first_day_is_a_gap(sim_tree, tmp_path, capsys):
    # The sim writes every store on every date, so a store whose rows
    # start a day late is missing data, not a late opening.
    _drop_line(_summary(sim_tree, "15"), "2024-06-15,8,")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    logged = capsys.readouterr().out
    assert "no_date_gaps" in logged
    assert "2024-06-15" in logged


def test_store_missing_the_last_day_is_a_gap(sim_tree, tmp_path, capsys):
    _drop_line(_summary(sim_tree, "17"), "2024-06-17,3,")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    logged = capsys.readouterr().out
    assert "no_date_gaps" in logged
    assert str(Path("06") / "17" / "store_summary.csv") in logged


def test_store_in_dim_stores_absent_from_every_file_is_a_gap(sim_tree, tmp_path, capsys):
    for day in ("15", "16", "17"):
        _drop_line(_summary(sim_tree, day), f"2024-06-{day},8,")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    logged = capsys.readouterr().out
    assert "no_date_gaps" in logged
    assert "'store_id': 8" in logged or "store_id=8" in logged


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
    logged = capsys.readouterr().out
    assert "department_store_days_match_summary" in logged
    assert str(Path("06") / "16" / "department_sales.csv") in logged


def test_department_rows_for_a_store_day_with_no_summary_row_fail(
    sim_tree, tmp_path, capsys,
):
    dept = _departments(sim_tree, "17")
    with dept.open("a", encoding="utf-8") as f:
        f.write("2024-06-17,9,1,1000.00,0.00,1000.00,650.00,350.00,0.35,20,50,50.00,0.0,False\n")
    assert _run_cli(sim_tree, tmp_path / "out") == 1
    logged = capsys.readouterr().out
    assert "department_store_days_match_summary" in logged
    assert str(Path("06") / "17" / "department_sales.csv") in logged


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
        "non_negative_sales_and_counts", str(Path("06") / "15" / "store_summary.csv"),
    )


def test_missing_store_sales_value_fails(sim_tree, tmp_path, capsys):
    _replace_in_file(_summary(sim_tree, "15"), ",87400.00,", ",nan,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "non_negative_sales_and_counts", "store_summary.csv",
    )


def test_negative_department_units_fail(sim_tree, tmp_path, capsys):
    _replace_in_file(_departments(sim_tree, "17"), ",210,525,", ",210,-525,")
    _assert_failed_cleanly(
        sim_tree, tmp_path / "out", capsys,
        "non_negative_sales_and_counts", str(Path("06") / "17" / "department_sales.csv"),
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
