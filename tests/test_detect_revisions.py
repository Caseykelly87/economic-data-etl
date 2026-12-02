"""Dated threshold revisions in the rules config.

A revision changes some band rules' thresholds from its effective date
on. Every row is judged by the thresholds in force on its own business
date, so dates before the first revision keep the original bands and the
frozen window's flags cannot move.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from src import detect_rules
from src.exceptions import DetectionConfigError

REPO_ROOT = Path(__file__).resolve().parent.parent
REAL_RULES = REPO_ROOT / "config" / "detection_rules.yaml"
BEFORE, AFTER = date(2025, 12, 31), date(2026, 1, 1)


def _base() -> dict:
    return yaml.safe_load(REAL_RULES.read_text(encoding="utf-8"))


def _write(tmp_path, cfg: dict) -> Path:
    cfg = dict(cfg)
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return path


def _with_revisions(tmp_path, revisions: list) -> dict:
    cfg = _base()
    cfg["revisions"] = revisions
    return detect_rules.load_rules_config(_write(tmp_path, cfg))


MARGIN_REVISION = {
    "effective_from": AFTER,
    "rules": {"gross_margin_band": {"regular": {"center": 0.4, "half_width": 0.141}}},
}


def _margin_day(d: date, margin: float) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    metrics = pd.DataFrame([{
        "date": d, "store_id": 1, "total_sales": 90000.0, "transaction_count": 2300,
        "avg_basket_size": 90000.0 / 2300, "labor_cost_pct": 0.11,
    }])
    dept = pd.DataFrame([{
        "date": d, "store_id": 1, "department_id": k, "net_sales": 9000.0,
        "transactions": 300, "units_sold": 500,
        "gross_margin_pct": margin if k == 7 else 0.40,
    } for k in range(1, 11)])
    dim = pd.DataFrame({
        "store_id": [1], "base_daily_revenue": [90000.0],
        "trade_area_profile": ["suburban-family"],
    })
    return metrics, dept, dim


def _margin_flags(cfg: dict, d: date, margin: float) -> pd.DataFrame:
    metrics, dept, dim = _margin_day(d, margin)
    promos = pd.DataFrame(columns=["department_id", "start_date", "end_date"])
    flags = detect_rules.run_all_rules(
        metrics, dim, cfg, department_metrics_df=dept, promotions_df=promos,
    )
    return flags[flags["rule_id"] == "gross_margin_band"]


def test_a_row_is_judged_by_the_band_in_force_on_its_date(tmp_path):
    """0.260 is under the original regular floor (0.262) and inside the
    revised one (0.259): flagged on 2025-12-31, not on 2026-01-01."""
    cfg = _with_revisions(tmp_path, [MARGIN_REVISION])
    before = _margin_flags(cfg, BEFORE, 0.260)
    assert list(before["expected_low"]) == [pytest.approx(0.262)]
    assert _margin_flags(cfg, AFTER, 0.260).empty
    after = _margin_flags(cfg, AFTER, 0.255)
    assert list(after["expected_low"]) == [pytest.approx(0.259)]


def test_a_revision_keeps_the_keys_it_does_not_name(tmp_path):
    cfg = _with_revisions(tmp_path, [MARGIN_REVISION])
    periods = detect_rules.rule_periods(cfg)
    assert [(p.start, p.end) for p in periods] == [(None, BEFORE), (AFTER, None)]
    revised = periods[1].rules["gross_margin_band"]
    assert revised["promotion"] == _base()["rules"]["gross_margin_band"]["promotion"]
    assert revised["enabled"] is True


def test_later_revisions_build_on_earlier_ones(tmp_path):
    second = {
        "effective_from": date(2027, 1, 1),
        "rules": {"labor_pct_band": {"bands_by_profile": {
            "suburban-family": {"center": 0.12, "half_width_pp": 0.01},
            "urban-dense": {"center": 0.13, "half_width_pp": 0.01},
            "value-market": {"center": 0.14, "half_width_pp": 0.01},
        }}},
    }
    periods = detect_rules.rule_periods(_with_revisions(tmp_path, [MARGIN_REVISION, second]))
    last = periods[2].rules
    assert last["gross_margin_band"]["regular"]["center"] == 0.4
    assert last["labor_pct_band"]["bands_by_profile"]["urban-dense"]["center"] == 0.13
    assert periods[1].end == date(2026, 12, 31)


def test_the_real_config_without_revisions_is_one_period():
    cfg = _base()
    cfg.pop("revisions", None)
    periods = detect_rules.rule_periods(cfg)
    assert len(periods) == 1 and periods[0].start is None and periods[0].end is None


def test_transactions_band_keeps_the_original_ticket_centers(tmp_path):
    """Its expected count divides base revenue by the profile's ticket
    center. Revising avg_ticket_band for price inflation must not move
    that expectation, so transactions_band reads the original centers."""
    revised = {
        "effective_from": AFTER,
        "rules": {"avg_ticket_band": {"bands_by_profile": {
            "suburban-family": {"center": 50.0, "band_pct": 0.07},
            "urban-dense": {"center": 40.0, "band_pct": 0.07},
            "value-market": {"center": 45.0, "band_pct": 0.07},
        }}},
    }
    cfg = _with_revisions(tmp_path, [revised])
    metrics, dept, dim = _margin_day(AFTER, 0.40)
    metrics["transaction_count"] = 1500
    flags = detect_rules.run_all_rules(metrics, dim, cfg)
    tx = flags[flags["rule_id"] == "transactions_band"]
    ticket_center = _base()["rules"]["avg_ticket_band"]["bands_by_profile"][
        "suburban-family"]["center"]
    ratio_lower = _base()["rules"]["transactions_band"]["ratio_lower"]
    assert list(tx["expected_low"]) == [pytest.approx(90000.0 / ticket_center * ratio_lower)]


@pytest.mark.parametrize("revision, message", [
    ({"effective_from": AFTER, "rules": {"yoy_comp": {"ratio_lower": 0.8}}},
     "cannot be revised"),
    ({"effective_from": AFTER, "rules": {"no_such_rule": {}}}, "cannot be revised"),
    ({"effective_from": "next year", "rules": {}}, "effective_from"),
    ({"rules": {}}, "effective_from"),
    ({"effective_from": AFTER, "rules": {"labor_pct_band": {"bands_by_profile": {
        "suburban-family": {"center": 0.12, "half_width_pp": 0.01}}}}},
     "no band"),
    ({"effective_from": AFTER, "rules": {"gross_margin_band": {"regular": {"center": 0.4}}}},
     "missing a required key"),
])
def test_a_bad_revision_is_a_config_error(tmp_path, revision, message):
    with pytest.raises(DetectionConfigError, match=message):
        _with_revisions(tmp_path, [revision])


def test_revision_dates_must_increase(tmp_path):
    later = dict(MARGIN_REVISION, effective_from=date(2026, 6, 1))
    with pytest.raises(DetectionConfigError, match="increasing"):
        _with_revisions(tmp_path, [later, MARGIN_REVISION])


def test_the_shipped_revision_starts_2026_and_leaves_the_fitted_window_alone():
    cfg = detect_rules.load_rules_config(REAL_RULES)
    periods = detect_rules.rule_periods(cfg)
    assert [(p.start, p.end) for p in periods] == [(None, BEFORE), (AFTER, None)]
    assert periods[0].rules == _base()["rules"]
    revised = {
        rule_id for rule_id in detect_rules.REVISABLE_RULE_IDS
        if periods[1].rules[rule_id] != periods[0].rules[rule_id]
    }
    assert revised == {"gross_margin_band", "avg_ticket_band", "labor_pct_band"}
    assert _margin_flags(cfg, BEFORE, 0.2600).shape[0] == 1
    assert _margin_flags(cfg, AFTER, 0.2600).empty
