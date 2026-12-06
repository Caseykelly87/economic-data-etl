"""Detection over a date range with history before it.

The database load detects one business date, or a range, at a time,
reading only the 364 days of store rows before it. The flags for those
dates must equal, to the bit, the flags a batch run over the whole window
gives them, which is what the committed anomaly_flags.parquet holds. Two
rules look back: yoy_comp (the same weekday 364 days earlier) and
revenue_zscore_28d (the 28 rows before the day), whose window statistics
come from the window alone, so where history starts cannot matter.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.detect_rules import (
    HISTORY_DAYS,
    detect_range,
    load_rules_config,
    run_all_rules,
    trailing_window_stats,
)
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


def _bounded(start: date) -> pd.DataFrame:
    """The history the database load reads: the HISTORY_DAYS before start."""
    since = start - timedelta(days=HISTORY_DAYS)
    return STORE[(STORE["date"] < start) & (STORE["date"] >= since)]


def _detect(start: date, end: date, history: pd.DataFrame | None = None) -> pd.DataFrame:
    if history is None:
        history = _bounded(start)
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


# One batch run over the whole window, with the current code.
BATCH = _detect(date(2024, 1, 1), date(2025, 12, 31), history=STORE.iloc[:0])


def _batch(start: date, end: date) -> pd.DataFrame:
    rows = BATCH[(BATCH["date"] >= start) & (BATCH["date"] <= end)]
    return rows.reset_index(drop=True)


def test_one_range_over_the_window_equals_the_committed_flags():
    """The committed file holds the flags of a running rolling sum, so the
    z-score values may differ in their last bits until it is regenerated;
    every flag, rule and severity is the same."""
    assert len(BATCH) == 476
    keys = ["date", "store_id", "rule_id", "severity_level"]
    pd.testing.assert_frame_equal(BATCH[keys], COMMITTED[keys], check_dtype=False)
    pd.testing.assert_frame_equal(BATCH, COMMITTED, check_dtype=False, rtol=1e-12, atol=0)


@pytest.mark.parametrize("day", [
    date(2024, 1, 1),    # no history at all
    date(2024, 1, 15),   # first day the z-score rule has 14 prior rows
    date(2024, 12, 30),  # first day yoy_comp has a row 364 days back
    date(2025, 1, 1),
    date(2025, 10, 29),  # a z-score flag whose last bits a running sum would move
    date(2025, 12, 31),
])
def test_a_single_day_with_bounded_history_equals_the_batch_run(day):
    _assert_same(_detect(day, day), _batch(day, day))


def test_every_30th_day_matches_and_the_flag_set_is_not_empty():
    total = 0
    day = date(2024, 1, 3)
    while day <= date(2025, 12, 31):
        flags = _detect(day, day)
        _assert_same(flags, _batch(day, day))
        total += len(flags)
        day += timedelta(days=30)
    assert total > 0


@pytest.mark.parametrize("extra_days", [0, 28, 91, 182, 400])
def test_where_history_starts_does_not_move_a_flag(extra_days):
    """History cut 364 days back, or any number of days earlier, gives the
    same flags to the bit (a pandas rolling sum moved them by up to 323
    ulps)."""
    for day in (date(2025, 1, 30), date(2025, 2, 18), date(2025, 10, 29), date(2025, 11, 2)):
        since = day - timedelta(days=HISTORY_DAYS + extra_days)
        history = STORE[(STORE["date"] < day) & (STORE["date"] >= since)]
        _assert_same(_detect(day, day, history=history), _batch(day, day))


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


def test_history_shorter_than_the_yoy_lookback_loses_the_yoy_flags():
    """Why the load reads 364 days and not just the z-score's 28 rows."""
    yoy_days = _batch(date(2025, 1, 1), date(2025, 12, 31))
    day = next(d for d in yoy_days.loc[yoy_days["rule_id"] == "yoy_comp", "date"])
    short = STORE[(STORE["date"] < day) & (STORE["date"] >= day - timedelta(days=60))]
    flags = _detect(day, day, history=short)
    assert "yoy_comp" in set(_batch(day, day)["rule_id"])
    assert "yoy_comp" not in set(flags["rule_id"])


# ---------------------------------------------------------------------------
# The z-score window statistics
# ---------------------------------------------------------------------------


def test_window_statistics_are_the_mean_and_sample_deviation_of_the_prior_rows():
    values = np.array([10.0, 12.0, 11.0, 15.0, 9.0, 14.0, 13.0, 8.0])
    mean, std = trailing_window_stats(values, window=4, min_periods=2)
    assert np.isnan(mean[:2]).all() and np.isnan(std[:2]).all()
    for i in range(2, len(values)):
        prior = values[max(0, i - 4):i]
        assert mean[i] == pytest.approx(prior.mean(), rel=1e-15)
        assert std[i] == pytest.approx(prior.std(ddof=1), rel=1e-15)


def test_a_windows_statistics_do_not_depend_on_rows_before_it():
    rng = np.random.default_rng(7)
    values = rng.normal(60_000.0, 6_000.0, 500)
    mean, std = trailing_window_stats(values, window=28, min_periods=14)
    for cut in (1, 13, 100, 300):
        cut_mean, cut_std = trailing_window_stats(values[cut:], window=28, min_periods=14)
        assert np.array_equal(cut_mean[28:], mean[cut + 28:])
        assert np.array_equal(cut_std[28:], std[cut + 28:])


# ---------------------------------------------------------------------------
# A store that opens part-way through: the look-back rules warm up
# ---------------------------------------------------------------------------

OPENING = date(2024, 3, 1)


def _young_store_frames(spike_days: list[int]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Store 1 trades from 2024-01-01, store 2 from OPENING; store 2's
    sales double on the given days after it opens (0 = opening day)."""
    rng = np.random.default_rng(11)
    rows = []
    day = date(2024, 1, 1)
    while day <= date(2025, 6, 30):
        for store_id, opened in ((1, date(2024, 1, 1)), (2, OPENING)):
            if day < opened:
                continue
            sales = 60_000.0 * (1 + rng.normal(0, 0.02))
            if store_id == 2 and (day - opened).days in spike_days:
                sales *= 2
            transactions = int(sales / 30.0)
            rows.append({
                "date": day, "store_id": store_id, "total_sales": sales,
                "transaction_count": transactions, "avg_basket_size": sales / transactions,
                "labor_cost_pct": 0.12,
            })
        day += timedelta(days=1)
    metrics = pd.DataFrame(rows)
    dim = pd.DataFrame({
        "store_id": [1, 2], "base_daily_revenue": [60_000.0, 60_000.0],
        "trade_area_profile": ["urban-dense", "urban-dense"],
    })
    return metrics, dim


def _store_two_flags(spike_days: list[int], rule_id: str) -> list[int]:
    metrics, dim = _young_store_frames(spike_days)
    flags = run_all_rules(metrics, dim, RULES)
    mine = flags[(flags["store_id"] == 2) & (flags["rule_id"] == rule_id)]
    return sorted((d - OPENING).days for d in mine["date"])


def test_a_new_store_gets_a_zscore_from_its_15th_day():
    """Days 0 to 13 have fewer than 14 prior rows; day 14 has 14."""
    flagged = _store_two_flags([5, 13, 20], "revenue_zscore_28d")
    assert min(flagged) >= 14
    assert 20 in flagged
    assert 14 in _store_two_flags([14], "revenue_zscore_28d")


def test_a_new_store_gets_a_yoy_comparison_from_day_364():
    """No row 364 days back before then; a spike on day 364 is compared
    with the opening day."""
    assert 300 not in _store_two_flags([300], "yoy_comp")
    assert 364 in _store_two_flags([364], "yoy_comp")
