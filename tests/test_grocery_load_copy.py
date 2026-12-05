"""The bulk-load payload for the landing tables, without a database.

The load streams each frame to Postgres with COPY, as CSV. Two rules
make that safe: every float is written so it parses back to the same
bits, and a missing value (NaN) becomes SQL NULL, not 0 or an empty
string. ``line_no`` restarts at 0 on each date, in frame order, which is
what lets ``ORDER BY date, line_no`` give back the batch row order.
"""

from __future__ import annotations

import csv
import io
import math
from datetime import date

import pandas as pd

from src.grocery_load import COPY_NULL, landing_csv
from src.schemas import DEPARTMENT_DAILY_METRICS_COLUMNS, STORE_DAILY_METRICS_COLUMNS
from tests.canonical_tree import DEPARTMENT, STORE


def _parse(payload: str) -> list[list[str]]:
    return list(csv.reader(io.StringIO(payload)))


def test_each_row_carries_the_run_and_its_position_within_its_date():
    frame = pd.DataFrame({
        "date": [date(2024, 1, 1), date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 1)],
        "store_id": [3, 1, 2, 2],
        "total_sales": [1.5, 2.5, 3.5, 4.5],
        "transaction_count": [1, 2, 3, 4],
        "avg_basket_size": [1.0, 1.0, 1.0, 1.0],
        "labor_cost_pct": [0.1, 0.1, 0.1, 0.1],
    })
    rows = _parse(landing_csv(frame, STORE_DAILY_METRICS_COLUMNS, run_id=42))
    assert [r[0] for r in rows] == ["2024-01-01", "2024-01-01", "2024-01-02", "2024-01-01"]
    assert [r[-2:] for r in rows] == [["42", "0"], ["42", "1"], ["42", "0"], ["42", "2"]]


def test_every_canonical_float_parses_back_to_the_same_bits():
    for frame, columns in (
        (STORE, STORE_DAILY_METRICS_COLUMNS),
        (DEPARTMENT, DEPARTMENT_DAILY_METRICS_COLUMNS),
    ):
        rows = _parse(landing_csv(frame, columns, run_id=1))
        assert len(rows) == len(frame)
        for i, column in enumerate(columns):
            if frame[column].dtype != "float64":
                continue
            parsed = [math.nan if r[i] == COPY_NULL else float(r[i]) for r in rows]
            pd.testing.assert_series_equal(
                pd.Series(parsed, name=column), frame[column].reset_index(drop=True),
                check_exact=True,
            )


def test_a_missing_value_is_null_and_an_empty_string_is_not():
    frame = pd.DataFrame({
        "a": [math.nan, 0.0, -0.0, math.inf],
        "b": ["", "x", "y", "z"],
        "date": [date(2024, 1, 1)] * 4,
    })
    rows = _parse(landing_csv(frame, ("a", "b"), run_id=1))
    assert [r[0] for r in rows] == [COPY_NULL, "0.0", "-0.0", "inf"]
    assert rows[0][1] == ""
