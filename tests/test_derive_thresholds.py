"""scripts/derive_thresholds.py: the band-setting method on hand-built data.

With ``tail=0`` the percentiles are the observed minimum and maximum, so
every expected value below is worked out from the rows by hand.
"""

from __future__ import annotations

import importlib.util
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "derive_thresholds.py"
_spec = importlib.util.spec_from_file_location("derive_thresholds", SCRIPT)
derive_thresholds = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(derive_thresholds)

START = date(2024, 1, 1)
DAYS = 400
RULES = {"rules": {"revenue_zscore_28d": {"window_days": 28, "min_history_days": 14}}}
NO_PROMOS = pd.DataFrame(columns=["department_id", "start_date", "end_date"])


def _inputs(sales_by_day, labor=0.10, ticket=40.0):
    dim = pd.DataFrame({
        "store_id": [1], "base_daily_revenue": [1000.0],
        "trade_area_profile": ["suburban-family"],
    })
    rows, dept = [], []
    for i, sales in enumerate(sales_by_day):
        d = START + timedelta(days=i)
        rows.append({
            "date": d, "store_id": 1, "total_sales": sales,
            "transaction_count": int(round(sales / ticket)),
            "avg_basket_size": ticket, "labor_cost_pct": labor,
        })
        for dept_id, margin in ((1, 0.30), (2, 0.40)):
            dept.append({"date": d, "store_id": 1, "department_id": dept_id,
                         "net_sales": sales / 2, "transactions": 10, "units_sold": 20,
                         "gross_margin_pct": margin})
    return pd.DataFrame(rows), pd.DataFrame(dept), dim


def _alternating(low=900.0, high=1100.0):
    return [low if i % 2 else high for i in range(DAYS)]


def test_revenue_bounds_are_the_observed_clean_range_on_each_side():
    metrics, dept, dim = _inputs(_alternating(950.0, 1200.0))
    out = derive_thresholds.derive(metrics, dept, dim, set(), RULES, NO_PROMOS, tail=0.0)
    # Ratios 0.95 and 1.20: each bound comes from its own tail.
    assert out["revenue_band"]["ratio_lower"] == pytest.approx(0.95)
    assert out["revenue_band"]["ratio_upper"] == pytest.approx(1.20)
    # 950 / 40 rounds to 24 transactions against 25 expected: 0.96.
    assert out["transactions_band"]["ratio_lower"] == pytest.approx(0.96)
    assert out["transactions_band"]["ratio_upper"] == pytest.approx(1.20)


def test_injected_store_days_do_not_widen_the_band():
    sales = _alternating(950.0, 1200.0)
    sales[100] = 5000.0
    metrics, dept, dim = _inputs(sales)
    injected = {(START + timedelta(days=100), 1)}
    out = derive_thresholds.derive(metrics, dept, dim, injected, RULES, NO_PROMOS, tail=0.0)
    assert out["revenue_band"]["ratio_upper"] == pytest.approx(1.20)
    assert out["clean_store_days"] == DAYS - 1


def test_yoy_uses_the_same_weekday_a_year_earlier_and_needs_both_days_clean():
    # Sales grow 10% after day 364, so every T-364 ratio is 1.1 except the
    # one whose prior day is injected (that prior day carries 5000).
    sales = [1000.0] * 364 + [1100.0] * (DAYS - 364)
    sales[10] = 5000.0
    metrics, dept, dim = _inputs(sales)
    injected = {(START + timedelta(days=10), 1)}
    out = derive_thresholds.derive(metrics, dept, dim, injected, RULES, NO_PROMOS, tail=0.0)
    assert out["yoy_comp"]["ratio_lower"] == pytest.approx(1.1)
    assert out["yoy_comp"]["ratio_upper"] == pytest.approx(1.1)
    assert out["yoy_comp"]["pairs"] == DAYS - 364 - 1


def test_profile_bands_are_centered_on_the_observed_range():
    metrics, dept, dim = _inputs(_alternating())
    metrics.loc[metrics.index % 2 == 0, "labor_cost_pct"] = 0.12
    metrics.loc[metrics.index % 2 == 0, "avg_basket_size"] = 44.0
    out = derive_thresholds.derive(metrics, dept, dim, set(), RULES, NO_PROMOS, tail=0.0)
    labor = out["labor_pct_band"]["suburban-family"]
    assert labor["center"] == pytest.approx(0.11)
    assert labor["half_width_pp"] == pytest.approx(0.01)
    ticket = out["avg_ticket_band"]["suburban-family"]
    assert ticket["center"] == pytest.approx(42.0)
    assert ticket["band_pct"] == pytest.approx(0.048)   # 2 / 42 = 0.0476, rounded up


def test_margin_bands_split_promoted_rows_from_regular_ones():
    """Department 1 runs a promotion on every tenth day with a margin of
    -0.1102 there. The promotion band takes that low; the regular band
    is set only by regular rows (department 1 at 0.30 on other days,
    department 2 at 0.40 every day)."""
    metrics, dept, dim = _inputs(_alternating())
    promo_days = [START + timedelta(days=i) for i in range(0, DAYS, 10)]
    promotions = pd.DataFrame(
        [{"department_id": 1, "start_date": d, "end_date": d} for d in promo_days]
    )
    is_promo = (dept["department_id"] == 1) & dept["date"].isin(promo_days)
    dept.loc[is_promo, "gross_margin_pct"] = -0.1102
    out = derive_thresholds.derive(metrics, dept, dim, set(), RULES, promotions, tail=0.0)
    regular = out["gross_margin_band"]["regular"]
    promotion = out["gross_margin_band"]["promotion"]
    assert regular["band"] == pytest.approx([0.30, 0.40])
    assert promotion["band"] == pytest.approx([-0.111, -0.110])
    assert promotion["store_days"] == len(promo_days)
    assert promotion["center"] - promotion["half_width"] <= -0.1102
