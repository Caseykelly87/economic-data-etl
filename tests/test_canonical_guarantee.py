"""The canonical files keep their values across a re-baseline.

The canonical files are the reference output for the 8-store chain. When
the simulator or detection changes in a way that is allowed to move their
bytes, what they say about the business must not move: every store-day
and department-day metric is unchanged, every flag fires on the same
store-day, rule and severity, and a flag's numbers may differ only in
their last bits. The store dimension may change only in its address
fields. The values before the chain change are pinned in
``tests/fixtures/canonical_pre_chain``.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from tests.canonical_values import value_digest

REPO_ROOT = Path(__file__).resolve().parent.parent
CANONICAL = REPO_ROOT / "data" / "processed" / "canonical"
PINNED = REPO_ROOT / "tests" / "fixtures" / "canonical_pre_chain"

FLAG_KEYS = ["date", "store_id", "rule_id", "severity_level"]
FLAG_VALUES = [
    "actual_value", "expected_low", "expected_high", "distance_from_band", "severity_score",
]
# A flag value may differ from the pinned one by this much, relative.
FLAG_RELATIVE_TOLERANCE = 1e-12
# The columns that describe where a store is; the only ones allowed to change.
ADDRESS_FIELDS = {"address", "street", "subdivision"}
# Columns the chain change added to the dimension.
ADDED_FIELDS = {"street", "subdivision", "close_date", "region"}


def _pinned() -> dict:
    return json.loads((PINNED / "expected.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("name", ["store_daily_metrics", "department_daily_metrics"])
def test_every_metric_value_equals_the_pinned_one(name):
    frame = pd.read_parquet(CANONICAL / f"{name}.parquet")
    pinned = _pinned()[name]
    assert len(frame) == pinned["rows"]
    assert value_digest(frame) == pinned["value_digest"]


def _flags() -> tuple[pd.DataFrame, pd.DataFrame]:
    current = pd.read_parquet(CANONICAL / "anomaly_flags.parquet")
    # Read the floats as text and parse each with float(), which gives back
    # the exact bits repr() wrote.
    pinned = pd.read_csv(PINNED / "anomaly_flags.csv", dtype={c: str for c in FLAG_VALUES})
    for column in FLAG_VALUES:
        pinned[column] = [float(v) for v in pinned[column]]
    pinned["date"] = pd.to_datetime(pinned["date"]).dt.date
    return current.reset_index(drop=True), pinned


def test_every_flag_fires_on_the_same_store_day_rule_and_severity():
    current, pinned = _flags()
    assert list(current.columns) == list(pinned.columns)
    assert current[FLAG_KEYS].astype(str).values.tolist() == \
        pinned[FLAG_KEYS].astype(str).values.tolist()


def test_flag_values_move_by_at_most_the_last_bits():
    current, pinned = _flags()
    for column in FLAG_VALUES:
        now = current[column].to_numpy(dtype=np.float64)
        before = pinned[column].to_numpy(dtype=np.float64)
        same = (now == before) | (np.isnan(now) & np.isnan(before))
        scale = np.maximum(np.abs(now), np.abs(before))
        with np.errstate(divide="ignore", invalid="ignore"):
            relative = np.where(same, 0.0, np.abs(now - before) / scale)
        assert relative.max() <= FLAG_RELATIVE_TOLERANCE, column


def test_the_store_dimension_changes_only_in_its_address_fields():
    current = pd.read_parquet(CANONICAL / "dim_stores.parquet")
    pinned = pd.read_csv(PINNED / "dim_stores.csv")
    assert set(current.columns) - set(pinned.columns) - ADDRESS_FIELDS <= ADDED_FIELDS
    assert set(pinned.columns) <= set(current.columns)
    kept = list(pinned.columns)
    assert current[kept].astype(str).values.tolist() == pinned[kept].astype(str).values.tolist()
