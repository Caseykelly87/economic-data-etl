"""Contract tests for the department_coverage structural-integrity rule.

These pin the rule against the committed canonical parquets. The
department-grain canonical carries a known set of store-days whose
department row counts deviate from the ten-department baseline: some
with a department missing, some with a department duplicated, injected
upstream by the simulation engine. The rule must fire on exactly those
store-days, and the committed anomaly_flags.parquet must carry those
findings alongside the statistical-band flags.

The contract pattern here differs from the band-rule contract in
test_sim_engine_contract.py: a band rule's contract is "values inside
the band produce no flag," while a structural rule's contract is "the
rule fires on the known structural irregularities and nowhere else." A
failure here means either the rule's behavior drifted or the canonical
anomaly_flags.parquet was regenerated from a different rule set or a
different department-grain canonical.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from src.detect_rules import load_rules_config, run_all_rules
from src.schemas import ANOMALY_FLAG_COLUMNS
from src.sim_ingest import load_promotions

REPO_ROOT = Path(__file__).resolve().parent.parent
CANONICAL = REPO_ROOT / "data" / "processed" / "canonical"
RULES_PATH = REPO_ROOT / "config" / "detection_rules.yaml"
# The sim's promotion schedule for seed 42, captured with the contract
# fixture; it is the schedule the committed canonical was built with.
PROMOTIONS_PATH = (
    REPO_ROOT / "tests" / "fixtures" / "sim_engine_contract" / "output"
    / "promotions" / "promotions.csv"
)

# Department-grain irregularities present in the canonical: store-days
# with 9 rows (a department missing) and with 11 rows (a department
# duplicated). Read directly off department_daily_metrics.parquet by the
# tests below; restated here as the contract figures. The canonical is
# the two-full-year window (2024-01-01 through 2025-12-31, 731 days).
EXPECTED_MISSING = 88
EXPECTED_DUPLICATE = 29
EXPECTED_STRUCTURAL = EXPECTED_MISSING + EXPECTED_DUPLICATE  # 117

# The two department-grain rules that fire on the canonical alongside
# department_coverage. gross_margin_band flags store-days with a margin
# outside its derived regular or promotion band; department_reconciliation
# flags store-days whose department net_sales do not sum to the store
# total: the 111 injected integrity breaches. An exact duplicate row is
# counted once, so the 29 duplicated-department store-days are flagged by
# department_coverage alone.
EXPECTED_MARGIN = 67
EXPECTED_RECONCILIATION = 111

# Store-day value-rule flag counts in the committed canonical. Their
# bands are derived at 0.1% tails per side (scripts/derive_thresholds.py),
# so each fires on a handful of ordinary store-days. Any regeneration
# that shifts these needs a matching update here and in the README.
EXPECTED_BAND_FLAGS = {
    "revenue_band": 19,
    "labor_pct_band": 64,
    "avg_ticket_band": 10,
    "transactions_band": 22,
    "yoy_comp": 18,
    "revenue_zscore_28d": 19,
}


def _irregular_store_days() -> set:
    """The (date, store_id) pairs whose department row count is not ten,
    read straight off the committed department-grain canonical."""
    department = pd.read_parquet(CANONICAL / "department_daily_metrics.parquet")
    row_counts = department.groupby(["date", "store_id"]).size()
    return set(row_counts[row_counts != 10].index)


def _run_detection() -> pd.DataFrame:
    """Run every rule against the committed canonical metric parquets."""
    metrics = pd.read_parquet(CANONICAL / "store_daily_metrics.parquet")
    department = pd.read_parquet(CANONICAL / "department_daily_metrics.parquet")
    dim_stores = pd.read_parquet(CANONICAL / "dim_stores.parquet")
    config = load_rules_config(RULES_PATH)
    return run_all_rules(
        metrics, dim_stores, config, department_metrics_df=department,
        promotions_df=load_promotions(PROMOTIONS_PATH),
    )


def test_rule_fires_on_exactly_the_irregular_canonical_store_days():
    """The rule flags every store-day whose department row count is not
    ten, and no well-formed store-day."""
    irregular = _irregular_store_days()
    structural = _run_detection().query("rule_id == 'department_coverage'")
    flagged = set(zip(structural["date"], structural["store_id"]))

    assert flagged == irregular
    assert len(structural) == EXPECTED_STRUCTURAL


def test_rule_distinguishes_missing_from_duplicated_departments():
    """actual_value carries the observed row count, so a missing
    department (9) and a duplicated one (11) stay distinguishable."""
    structural = _run_detection().query("rule_id == 'department_coverage'")

    assert (structural["actual_value"] == 9.0).sum() == EXPECTED_MISSING
    assert (structural["actual_value"] == 11.0).sum() == EXPECTED_DUPLICATE
    assert set(structural["severity_level"]) == {"warning"}
    assert (structural["expected_low"] == 10.0).all()
    assert (structural["expected_high"] == 10.0).all()
    assert (structural["distance_from_band"] == 1.0).all()


def test_well_formed_store_days_are_not_flagged():
    """The store-days with exactly ten departments are left clean, and
    they are the large majority of the canonical."""
    department = pd.read_parquet(CANONICAL / "department_daily_metrics.parquet")
    row_counts = department.groupby(["date", "store_id"]).size()
    well_formed = set(row_counts[row_counts == 10].index)

    structural = _run_detection().query("rule_id == 'department_coverage'")
    flagged = set(zip(structural["date"], structural["store_id"]))

    assert flagged.isdisjoint(well_formed)
    assert len(well_formed) == len(row_counts) - EXPECTED_STRUCTURAL


def test_committed_anomaly_flags_carries_structural_findings():
    """The committed canonical anomaly_flags.parquet includes the
    structural flags alongside the unchanged statistical-band flags."""
    flags = pd.read_parquet(CANONICAL / "anomaly_flags.parquet")
    counts = flags["rule_id"].value_counts().to_dict()

    assert tuple(flags.columns) == ANOMALY_FLAG_COLUMNS
    assert counts["department_coverage"] == EXPECTED_STRUCTURAL
    assert counts["gross_margin_band"] == EXPECTED_MARGIN
    assert counts["department_reconciliation"] == EXPECTED_RECONCILIATION
    for rule_id, expected in EXPECTED_BAND_FLAGS.items():
        assert counts[rule_id] == expected
    assert len(flags) == (
        EXPECTED_STRUCTURAL
        + EXPECTED_MARGIN
        + EXPECTED_RECONCILIATION
        + sum(EXPECTED_BAND_FLAGS.values())
    )


def test_committed_flags_match_a_fresh_detection_run():
    """The committed anomaly_flags.parquet is exactly what the current
    rules and config produce from the committed metrics, so a threshold
    or rule change cannot ship without regenerating the canonical files."""
    committed = pd.read_parquet(CANONICAL / "anomaly_flags.parquet")
    fresh = _run_detection()
    pd.testing.assert_frame_equal(
        committed.reset_index(drop=True), fresh.reset_index(drop=True),
        check_dtype=False,
    )
