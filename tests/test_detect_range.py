"""Detection over a date range with history before it.

The database load detects one business date, or a range, at a time. The
flags for those dates must equal the flags a batch run over the whole
window gives them, which is what the committed anomaly_flags.parquet
holds. Two rules look back: yoy_comp (the same weekday 364 days earlier)
and revenue_zscore_28d (the 28 rows before the day).
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

from src.detect_rules import detect_range, load_rules_config
from src.exceptions import DetectionInputError
from src.sim_ingest import load_promotions

REPO_ROOT = Path(__file__).resolve().parent.parent
CANONICAL = REPO_ROOT / "data" / "processed" / "canonical"
RULES = load_rules_config(REPO_ROOT / "config" / "detection_rules.yaml")
PROMOTIONS = load_promotions(
    REPO_ROOT / "tests" / "fixtures" / "sim_engine_contract" / "output"
    / "promotions" / "promotions.csv"
)
STORE = pd.read_parquet(CANONICAL / "store_daily_metrics.parquet")
DEPARTMENT = pd.read_parquet(CANONICAL / "department_daily_metrics.parquet")
DIM = pd.read_parquet(CANONICAL / "dim_stores.parquet")
COMMITTED = pd.read_parquet(CANONICAL / "anomaly_flags.parquet")


def _detect(start: date, end: date, history: pd.DataFrame | None = None) -> pd.DataFrame:
    if history is None:
        history = STORE[STORE["date"] < start]
    in_range = STORE[(STORE["date"] >= start) & (STORE["date"] <= end)]
    dept = DEPARTMENT[(DEPARTMENT["date"] >= start) & (DEPARTMENT["date"] <= end)]
    return detect_range(
        history, in_range, dept, DIM, RULES, start=start, end=end, promotions_df=PROMOTIONS,
    )


def _assert_same(actual: pd.DataFrame, expected: pd.DataFrame) -> None:
    """Same rows, order and values to the bit. Dtypes are not compared: an
    empty frame built in memory has object columns where parquet gives
    strings."""
    pd.testing.assert_frame_equal(actual, expected, check_dtype=False, check_exact=True)


def _committed(start: date, end: date) -> pd.DataFrame:
    rows = COMMITTED[(COMMITTED["date"] >= start) & (COMMITTED["date"] <= end)]
    return rows.reset_index(drop=True)


def test_one_range_over_the_window_equals_the_committed_flags():
    flags = _detect(date(2024, 1, 1), date(2025, 12, 31))
    assert len(flags) == 476
    _assert_same(flags, _committed(date(2024, 1, 1), date(2025, 12, 31)))


@pytest.mark.parametrize("day", [
    date(2024, 1, 1),    # no history at all
    date(2024, 1, 15),   # first day the z-score rule has 14 prior rows
    date(2024, 12, 30),  # first day yoy_comp has a row 364 days back
    date(2025, 1, 1),
    date(2025, 10, 29),  # a z-score flag whose score depends on the full history
    date(2025, 12, 31),
])
def test_a_single_day_with_database_history_equals_the_batch_run(day):
    _assert_same(_detect(day, day), _committed(day, day))


def test_every_30th_day_matches_and_the_flag_set_is_not_empty():
    total = 0
    day = date(2024, 1, 3)
    while day <= date(2025, 12, 31):
        flags = _detect(day, day)
        _assert_same(flags, _committed(day, day))
        total += len(flags)
        day += timedelta(days=30)
    assert total > 0


def test_flags_outside_the_range_are_not_returned():
    flags = _detect(date(2025, 3, 1), date(2025, 3, 31))
    assert flags["date"].between(date(2025, 3, 1), date(2025, 3, 31)).all()


def test_history_that_stops_short_of_the_range_is_refused():
    """A hole between history and the range would shift both lookbacks."""
    start = date(2025, 3, 1)
    history = STORE[STORE["date"] < date(2025, 2, 20)]
    with pytest.raises(DetectionInputError, match="history ends before"):
        _detect(start, start, history=history)


def test_store_rows_outside_the_range_are_refused():
    start = date(2025, 3, 1)
    in_range = STORE[STORE["date"] >= start]
    with pytest.raises(DetectionInputError, match="outside the range"):
        detect_range(
            STORE[STORE["date"] < start], in_range, DEPARTMENT.iloc[:0], DIM, RULES,
            start=start, end=start, promotions_df=PROMOTIONS,
        )


def test_history_cut_to_the_longest_lookback_is_not_enough():
    """Why the load reads every earlier row: with only 392 days of history
    the z-score flags on 2025-10-29 move in their last bits, so the
    database would disagree with the committed file."""
    day = date(2025, 10, 29)
    short = STORE[(STORE["date"] < day) & (STORE["date"] >= day - timedelta(days=392))]
    flags = _detect(day, day, history=short)
    committed = _committed(day, day)
    with pytest.raises(AssertionError):
        _assert_same(flags, committed)
    pd.testing.assert_frame_equal(flags, committed, check_dtype=False, rtol=1e-12)
