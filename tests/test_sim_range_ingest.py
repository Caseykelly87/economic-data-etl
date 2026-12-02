"""Loading a date range from a sim output tree.

The daily job hands the load a sim output folder that holds more dates
than the ones it loads: each sim ``run`` writes the anchor date, the six
days before it and the same date a year earlier. A ranged load reads only
the business dates it was asked for, treats the other folders as none of
its business, and fails when a requested date has no folder.
"""

from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

import pytest

from src.exceptions import ReconciliationError
from src.sim_cli import DEPARTMENT_OUTPUT_FILENAME, OUTPUT_FILENAME, build_outputs
from src.sim_ingest import date_range, load_department_sales, load_store_summaries

HAPPY = Path(__file__).parent / "fixtures" / "sim_engine" / "happy" / "output"


@pytest.fixture
def tree_with_extra_folders(tmp_path) -> Path:
    """The happy tree (2024-06-15..17) plus a year-ago folder and a folder
    whose CSV would fail validation if it were read."""
    root = tmp_path / "output"
    shutil.copytree(HAPPY, root)
    year_ago = root / "daily" / "2023" / "06" / "16"
    shutil.copytree(root / "daily" / "2024" / "06" / "16", year_ago)
    for name in ("store_summary.csv", "department_sales.csv"):
        path = year_ago / name
        path.write_text(path.read_text().replace("2024-06-16", "2023-06-16"))
    broken = root / "daily" / "2024" / "06" / "20"
    broken.mkdir(parents=True)
    (broken / "store_summary.csv").write_text("not,a,valid,file\n")
    return root


def test_date_range_is_inclusive():
    assert date_range(date(2024, 6, 15), date(2024, 6, 17)) == [
        date(2024, 6, 15), date(2024, 6, 16), date(2024, 6, 17),
    ]
    with pytest.raises(ValueError, match="after"):
        date_range(date(2024, 6, 17), date(2024, 6, 15))


def test_ranged_load_reads_only_the_requested_dates(tree_with_extra_folders):
    dates = [date(2024, 6, 16)]
    stores = list(load_store_summaries(tree_with_extra_folders, dates=dates))
    departments = list(load_department_sales(tree_with_extra_folders, dates=dates))
    assert {r.date for r in stores} == {date(2024, 6, 16)}
    assert {r.date for r in departments} == {date(2024, 6, 16)}
    assert len(stores) == 8


def test_ranged_build_validates_only_its_own_dates(tree_with_extra_folders):
    """Row counts, folder dates and gaps are checked over the requested
    dates; the year-ago folder and the broken folder are not read."""
    outputs = build_outputs(
        tree_with_extra_folders, dates=date_range(date(2024, 6, 16), date(2024, 6, 17)),
    )
    assert sorted(set(outputs[OUTPUT_FILENAME]["date"])) == [
        date(2024, 6, 16), date(2024, 6, 17),
    ]
    assert set(outputs[DEPARTMENT_OUTPUT_FILENAME]["date"]) == {
        date(2024, 6, 16), date(2024, 6, 17),
    }


def test_ranged_build_equals_the_same_dates_cut_from_a_full_build():
    full = build_outputs(HAPPY)[OUTPUT_FILENAME]
    ranged = build_outputs(HAPPY, dates=[date(2024, 6, 17)])[OUTPUT_FILENAME]
    expected = full[full["date"] == date(2024, 6, 17)].reset_index(drop=True)
    assert ranged.equals(expected)


def test_a_requested_date_without_a_folder_stops_the_load(tree_with_extra_folders):
    with pytest.raises(ReconciliationError, match="no folder for a requested date") as excinfo:
        build_outputs(
            tree_with_extra_folders, dates=date_range(date(2024, 6, 17), date(2024, 6, 18)),
        )
    assert excinfo.value.context["missing_date"] == "2024-06-18"


def test_a_requested_date_with_empty_files_is_a_gap(tmp_path):
    """The gap rule spans the requested range, not only the dates that
    have rows: a folder whose CSVs hold just a header is missing data."""
    from src.exceptions import DataQualityError

    root = tmp_path / "output"
    shutil.copytree(HAPPY, root)
    day = root / "daily" / "2024" / "06" / "16"
    for name in ("store_summary.csv", "department_sales.csv"):
        path = day / name
        path.write_text(path.read_text().splitlines(keepends=True)[0])

    with pytest.raises(DataQualityError, match="no store summary row") as excinfo:
        build_outputs(root, dates=date_range(date(2024, 6, 16), date(2024, 6, 17)))
    assert excinfo.value.context["missing_date"] == "2024-06-16"
