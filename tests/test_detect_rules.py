"""Tests for src.detect_rules: pure-pandas exception detection rules.

Every rule is exercised in isolation with synthetic in-memory frames so
band edges, severity buckets, and skip behaviors are pinned without
involvement from the YAML loader or the parquet IO layer.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src import detect_rules
from src.exceptions import DetectionConfigError, DetectionInputError
from src.schemas import ANOMALY_FLAG_COLUMNS, RULE_IDS, SEVERITY_LEVELS

# ----- helpers ----------------------------------------------------------------


def _metric_row(
    d: date,
    store_id: int,
    sales: float,
    txns: int,
    labor_pct: float,
) -> dict:
    basket = sales / txns if txns > 0 else float("nan")
    return {
        "date": d,
        "store_id": store_id,
        "total_sales": sales,
        "transaction_count": txns,
        "avg_basket_size": basket,
        "labor_cost_pct": labor_pct,
    }


def _metrics_df(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df["store_id"] = df["store_id"].astype(np.int64)
    df["transaction_count"] = df["transaction_count"].astype(np.int64)
    return df


def _single_store_dim(store_id: int, base: float, profile: str) -> pd.DataFrame:
    return pd.DataFrame({
        "store_id": [store_id],
        "base_daily_revenue": [base],
        "trade_area_profile": [profile],
    })


def _dept_row(d: date, store_id: int, dept_id: int) -> dict:
    """One department_daily_metrics row. Values past the first three
    columns are filler; the structural rule reads only date, store_id,
    and department_id."""
    return {
        "date": d,
        "store_id": store_id,
        "department_id": dept_id,
        "net_sales": 1000.0,
        "transactions": 50,
        "units_sold": 120,
        "gross_margin_pct": 0.30,
    }


def _dept_df(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df["store_id"] = df["store_id"].astype(np.int64)
    df["department_id"] = df["department_id"].astype(np.int64)
    return df


def _promos(*rows: tuple[int, date, date]) -> pd.DataFrame:
    """Promotions frame: (department_id, start_date, end_date) rows."""
    return pd.DataFrame(
        [{"department_id": d, "start_date": s, "end_date": e} for d, s, e in rows],
        columns=["department_id", "start_date", "end_date"],
    )


def _ten_departments(d: date, store_id: int) -> list[dict]:
    """A well-formed store-day: ten distinct department rows."""
    return [_dept_row(d, store_id, dept_id) for dept_id in range(1, 11)]


# ==============================================================================
# load_rules_config
# ==============================================================================


def test_load_rules_config_returns_dict(tmp_path):
    real = Path(__file__).resolve().parent.parent / "config" / "detection_rules.yaml"
    cfg = detect_rules.load_rules_config(real)
    assert isinstance(cfg, dict)
    assert "rules" in cfg and "severity" in cfg


def test_load_rules_config_missing_section_raises(tmp_path):
    bad = tmp_path / "bad.yaml"
    bad.write_text("severity:\n  info_max: 1.0\n", encoding="utf-8")
    with pytest.raises(DetectionConfigError):
        detect_rules.load_rules_config(bad)


def test_a_rules_file_may_band_a_profile_the_pipeline_config_never_names(tmp_path):
    """The rules file declares its profiles: a chain with a fourth trade
    area type ships its own bands and nothing else."""
    path = tmp_path / "rules.yaml"
    path.write_text(
        "rules:\n"
        "  revenue_band: { enabled: true, ratio_lower: 0.75, ratio_upper: 1.25 }\n"
        "  labor_pct_band:\n"
        "    enabled: true\n"
        "    bands_by_profile:\n"
        "      rural-edge: { center: 0.10, half_width_pp: 0.05 }\n"
        "  avg_ticket_band: { enabled: false }\n"
        "  transactions_band: { enabled: false }\n"
        "  yoy_comp: { enabled: false }\n"
        "  revenue_zscore_28d: { enabled: false }\n"
        "  department_coverage: { enabled: false }\n"
        "  gross_margin_band: { enabled: false }\n"
        "  department_reconciliation: { enabled: false }\n"
        "severity: { info_max: 1.0, warning_max: 2.0 }\n",
        encoding="utf-8",
    )
    cfg = detect_rules.load_rules_config(path)
    dim = _single_store_dim(9, 40000.0, "rural-edge")
    rows = [_metric_row(date(2024, 6, 15), 9, 40000.0, 1000, 0.20)]
    flags = detect_rules.run_all_rules(_metrics_df(rows), dim, cfg)
    labor = flags[flags["rule_id"] == "labor_pct_band"]
    assert list(labor["store_id"]) == [9]
    assert list(labor["expected_high"]) == [pytest.approx(0.15)]


def test_bands_by_profile_must_be_a_mapping(tmp_path):
    path = _config_with(
        tmp_path,
        "  labor_pct_band:\n"
        "    enabled: true\n"
        "    bands_by_profile: [suburban-family]",
    )
    with pytest.raises(DetectionConfigError, match="bands_by_profile must map"):
        detect_rules.load_rules_config(path)


def _config_with(tmp_path, rule_block: str):
    """Write a rules YAML with every rule disabled except ``rule_block``."""
    others = [r for r in (
        "revenue_band", "labor_pct_band", "avg_ticket_band", "transactions_band",
        "yoy_comp", "revenue_zscore_28d", "department_coverage",
        "gross_margin_band", "department_reconciliation",
    ) if not rule_block.lstrip().startswith(r + ":")]
    lines = ["rules:", rule_block] + [f"  {r}: {{ enabled: false }}" for r in others]
    lines.append("severity: { info_max: 1.0, warning_max: 2.0 }")
    path = tmp_path / "rules.yaml"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_load_rules_config_missing_threshold_key_is_a_config_error(tmp_path):
    """A typo in a threshold name must surface as DetectionConfigError
    naming the rule and key, not a KeyError mid-run."""
    path = _config_with(tmp_path, "  yoy_comp: { enabled: true, ratio_lower: 0.8 }")
    with pytest.raises(DetectionConfigError) as excinfo:
        detect_rules.load_rules_config(path)
    assert excinfo.value.context["rule_id"] == "yoy_comp"
    assert excinfo.value.context["missing_keys"] == ["ratio_upper"]


def test_load_rules_config_requires_the_fitted_zscore_threshold(tmp_path):
    """The z-score threshold is fitted from the data (2.43 in the shipped
    config), so a config without it is an error rather than a silent
    fallback to some other value."""
    path = _config_with(
        tmp_path, "  revenue_zscore_28d: { enabled: true, window_days: 28 }",
    )
    with pytest.raises(DetectionConfigError) as excinfo:
        detect_rules.load_rules_config(path)
    assert excinfo.value.context["rule_id"] == "revenue_zscore_28d"
    assert excinfo.value.context["missing_keys"] == ["zscore_threshold"]


def test_load_rules_config_missing_profile_band_key_is_a_config_error(tmp_path):
    path = _config_with(
        tmp_path,
        "  avg_ticket_band:\n"
        "    enabled: true\n"
        "    bands_by_profile:\n"
        "      urban-dense: { center: 28.0 }",
    )
    with pytest.raises(DetectionConfigError) as excinfo:
        detect_rules.load_rules_config(path)
    assert excinfo.value.context["profile"] == "urban-dense"
    assert excinfo.value.context["missing_keys"] == ["band_pct"]


def test_store_whose_profile_has_no_band_stops_detection(
    sample_dim_stores_df, detection_rules_config
):
    """A store with a profile the config does not band would be skipped
    by the labor, ticket and transactions rules. Detection refuses."""
    dim = sample_dim_stores_df.copy()
    dim.loc[dim["store_id"] == 3, "trade_area_profile"] = "rural-highway"
    rows = [_metric_row(date(2024, 6, 15), 3, 85000.0, 2237, 0.105)]
    with pytest.raises(DetectionInputError) as excinfo:
        detect_rules.run_all_rules(_metrics_df(rows), dim, detection_rules_config)
    assert excinfo.value.context["store_ids"] == [3]
    assert excinfo.value.context["profiles"] == ["rural-highway"]
    assert "store 3 (profile rural-highway)" in excinfo.value.message


# ==============================================================================
# run_all_rules: orchestrator-level invariants
# ==============================================================================


def test_orchestrator_columns_match_anomaly_flag_schema(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config
    )
    assert tuple(result.columns) == ANOMALY_FLAG_COLUMNS


def test_orchestrator_empty_input_returns_empty_frame(
    sample_dim_stores_df, detection_rules_config
):
    empty = pd.DataFrame(
        columns=["date", "store_id", "total_sales", "transaction_count",
                 "avg_basket_size", "labor_cost_pct"]
    )
    result = detect_rules.run_all_rules(empty, sample_dim_stores_df, detection_rules_config)
    assert tuple(result.columns) == ANOMALY_FLAG_COLUMNS
    assert len(result) == 0


def test_orchestrator_all_in_band_returns_empty_frame(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """sample_metrics_df is constructed inside-band on every dimension."""
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config
    )
    assert len(result) == 0


def test_orchestrator_sorted_by_date_store_rule(
    sample_dim_stores_df, detection_rules_config
):
    rows = [
        _metric_row(date(2024, 6, 15), 1, 10000.0, 263, 0.30),  # multiple breaches
        _metric_row(date(2024, 6, 16), 1, 10000.0, 263, 0.30),
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert len(result) > 0
    triples = list(zip(result["date"], result["store_id"], result["rule_id"]))
    assert triples == sorted(triples)


def test_orchestrator_idempotent(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    df = sample_metrics_df.copy()
    df.loc[0, "total_sales"] = 5000.0
    df.loc[0, "labor_cost_pct"] = 0.05
    a = detect_rules.run_all_rules(df, sample_dim_stores_df, detection_rules_config)
    b = detect_rules.run_all_rules(df, sample_dim_stores_df, detection_rules_config)
    assert a.equals(b)


def test_orchestrator_orphan_store_id_raises(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 999, 50000.0, 1500, 0.10)]
    with pytest.raises(DetectionInputError) as excinfo:
        detect_rules.run_all_rules(
            _metrics_df(rows), sample_dim_stores_df, detection_rules_config
        )
    assert "999" in str(excinfo.value)


def test_orchestrator_disabled_rule_produces_no_flags(
    sample_dim_stores_df, detection_rules_config
):
    """A rule with enabled: false must never emit a flag."""
    cfg = detection_rules_config.copy()
    cfg["rules"] = {k: v.copy() for k, v in cfg["rules"].items()}
    cfg["rules"]["revenue_band"]["enabled"] = False
    rows = [_metric_row(date(2024, 6, 15), 1, 5000.0, 1900, 0.105)]  # would fire revenue_band
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, cfg
    )
    assert (result["rule_id"] == "revenue_band").sum() == 0


# ==============================================================================
# revenue_band
# ==============================================================================


def test_revenue_band_in_band_no_flag(sample_dim_stores_df, detection_rules_config):
    rows = [_metric_row(date(2024, 6, 15), 1, 95000.0, 2500, 0.105)]  # exactly at expected
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "revenue_band").sum() == 0


def _revenue_edges(config: dict, base: float = 95000.0) -> tuple[float, float, float]:
    cfg = config["rules"]["revenue_band"]
    low, high = base * cfg["ratio_lower"], base * cfg["ratio_upper"]
    return low, high, (high - low) / 2


def test_revenue_band_half_of_expected_revenue_fires(
    sample_dim_stores_df, detection_rules_config
):
    """A store-day at half its base revenue is a 50% collapse and must
    flag with the configured bounds."""
    rows = [_metric_row(date(2024, 6, 15), 1, 95000.0 * 0.5, 1250, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "revenue_band"]
    assert len(flags) == 1
    low, _, _ = _revenue_edges(detection_rules_config)
    assert flags["expected_low"].iloc[0] == pytest.approx(low)
    assert flags["distance_from_band"].iloc[0] == pytest.approx(low - 47500.0)


def test_revenue_band_lower_and_upper_bounds_are_independent(sample_dim_stores_df):
    """ratio_lower and ratio_upper set each edge on its own: 0.80 and 1.60
    of base 95000 give [76000, 152000]."""
    cfg = {"rules": {r: {"enabled": False} for r in (
        "labor_pct_band", "avg_ticket_band", "transactions_band", "yoy_comp",
        "revenue_zscore_28d", "department_coverage", "gross_margin_band",
        "department_reconciliation",
    )}, "severity": {"info_max": 1.0, "warning_max": 2.0}}
    cfg["rules"]["revenue_band"] = {"enabled": True, "ratio_lower": 0.80, "ratio_upper": 1.60}
    rows = [
        _metric_row(date(2024, 6, 15), 1, 75000.0, 1974, 0.105),   # below 76000
        _metric_row(date(2024, 6, 16), 1, 150000.0, 3947, 0.105),  # inside
    ]
    flags = detect_rules.run_all_rules(_metrics_df(rows), sample_dim_stores_df, cfg)
    assert flags["date"].tolist() == [date(2024, 6, 15)]
    assert flags["expected_low"].iloc[0] == pytest.approx(76000.0)
    assert flags["expected_high"].iloc[0] == pytest.approx(152000.0)
    assert flags["severity_score"].iloc[0] == pytest.approx(1000.0 / 38000.0)


def test_revenue_band_just_outside_lower_edge_info_severity(
    sample_dim_stores_df, detection_rules_config
):
    # 1000 below the lower edge scores 1000 / half_width, well under 1: info.
    low, _, _ = _revenue_edges(detection_rules_config)
    rows = [_metric_row(date(2024, 6, 15), 1, low - 1000.0, 974, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "revenue_band"]
    assert len(flags) == 1
    assert flags["severity_level"].iloc[0] == "info"


def test_revenue_band_far_outside_critical_severity(
    sample_dim_stores_df, detection_rules_config
):
    # A score above 2 needs a distance above 2 x half_width past an edge.
    _, high, half_width = _revenue_edges(detection_rules_config)
    actual = high + 2 * half_width + 1000.0
    rows = [_metric_row(date(2024, 6, 15), 1, actual, 7105, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "revenue_band"]
    assert len(flags) == 1
    assert flags["severity_level"].iloc[0] == "critical"


def test_revenue_band_actual_above_upper_edge_fires(
    sample_dim_stores_df, detection_rules_config
):
    _, high, _ = _revenue_edges(detection_rules_config)
    actual = high + 8000.0
    rows = [_metric_row(date(2024, 6, 15), 1, actual, 4210, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "revenue_band"]
    assert len(flags) == 1
    assert flags["actual_value"].iloc[0] == pytest.approx(actual)
    assert flags["distance_from_band"].iloc[0] == pytest.approx(8000.0)


# ==============================================================================
# labor_pct_band
# ==============================================================================


def test_labor_pct_band_in_band_no_flag(sample_dim_stores_df, detection_rules_config):
    rows = [_metric_row(date(2024, 6, 15), 1, 87400.0, 2300, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "labor_pct_band").sum() == 0


def test_labor_pct_band_above_upper_edge_fires(
    sample_dim_stores_df, detection_rules_config
):
    # suburban-family center 0.105, half_width 0.05 gives upper 0.155.
    rows = [_metric_row(date(2024, 6, 15), 1, 87400.0, 2300, 0.20)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "labor_pct_band"]
    assert len(flags) == 1
    assert flags["actual_value"].iloc[0] == pytest.approx(0.20)


def test_labor_pct_band_skipped_when_total_sales_zero(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 1, 0.0, 0, 0.50)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "labor_pct_band").sum() == 0


def test_labor_pct_band_skipped_when_pct_nan(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 1, 87400.0, 2300, float("nan"))]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "labor_pct_band").sum() == 0


# ==============================================================================
# avg_ticket_band
# ==============================================================================


def test_avg_ticket_band_in_band_no_flag(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 4, 56000.0, 2000, 0.115)]  # basket 28.0
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "avg_ticket_band").sum() == 0


def test_avg_ticket_band_above_upper_edge_fires(
    sample_dim_stores_df, detection_rules_config
):
    # urban-dense center 28, band_pct 0.20 gives upper 33.6.
    # 56000 / 1000 = 56, way above.
    rows = [_metric_row(date(2024, 6, 15), 4, 56000.0, 1000, 0.115)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "avg_ticket_band"]
    assert len(flags) == 1
    assert flags["severity_level"].iloc[0] == "critical"


def test_avg_ticket_band_skipped_when_total_sales_zero(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 4, 0.0, 0, 0.115)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "avg_ticket_band").sum() == 0


# ==============================================================================
# transactions_band
# ==============================================================================


def test_transactions_band_in_band_no_flag(
    sample_dim_stores_df, detection_rules_config
):
    # store 7 (value-market): expected = base 55000 / that profile's ticket
    # center; 1581 sits well inside the configured band.
    rows = [_metric_row(date(2024, 6, 15), 7, 50600.0, 1581, 0.120)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "transactions_band").sum() == 0


def test_transactions_band_below_lower_edge_fires(
    sample_dim_stores_df, detection_rules_config
):
    # store 7 expected about 1,726 transactions; 600 is below the band.
    rows = [_metric_row(date(2024, 6, 15), 7, 50600.0, 600, 0.120)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "transactions_band"]
    assert len(flags) == 1
    assert flags["actual_value"].iloc[0] == pytest.approx(600.0)


def test_transactions_band_half_of_expected_transactions_fires(
    sample_dim_stores_df, detection_rules_config
):
    """Store 7 (value-market) at half its expected transaction count
    flags against the configured lower bound."""
    cfg = detection_rules_config["rules"]
    center = cfg["avg_ticket_band"]["bands_by_profile"]["value-market"]["center"]
    expected = 55000.0 / center
    actual = round(expected * 0.5)
    rows = [_metric_row(date(2024, 6, 15), 7, actual * center, actual, 0.120)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "transactions_band"]
    assert len(flags) == 1
    assert flags["expected_low"].iloc[0] == pytest.approx(
        expected * cfg["transactions_band"]["ratio_lower"]
    )


def test_transactions_band_skipped_when_total_sales_zero(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 7, 0.0, 0, 0.120)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "transactions_band").sum() == 0


# ==============================================================================
# yoy_comp
# ==============================================================================


def test_yoy_comp_silently_skipped_without_prior_year_row(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 1, 87400.0, 2300, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "yoy_comp").sum() == 0


def test_yoy_comp_compares_against_the_same_weekday_last_year(
    sample_dim_stores_df, detection_rules_config
):
    """Retail comps line up weekdays: Saturday 2025-06-14 is compared with
    Saturday 2024-06-15, 364 days earlier, not with Friday 2024-06-14.

    The Friday row would give an in-range ratio of 1.0; the Saturday row
    gives 0.5 and fires. Only the Saturday comparison may count.
    """
    rows = [
        _metric_row(date(2024, 6, 14), 1, 50000.0, 1316, 0.105),   # Fri, T-365
        _metric_row(date(2024, 6, 15), 1, 100000.0, 2632, 0.105),  # Sat, T-364
        _metric_row(date(2025, 6, 14), 1, 50000.0, 1316, 0.105),   # Sat
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "yoy_comp"]
    assert date(2025, 6, 14).weekday() == date(2024, 6, 15).weekday()
    assert flags["date"].tolist() == [date(2025, 6, 14)]
    assert flags["actual_value"].iloc[0] == pytest.approx(0.5)


def test_yoy_comp_in_range_no_flag(
    sample_dim_stores_df, detection_rules_config
):
    """Same revenue on the same weekday a year apart: ratio 1.0, no flag."""
    rows = [
        _metric_row(date(2024, 6, 15), 1, 87400.0, 2300, 0.105),
        _metric_row(date(2025, 6, 14), 1, 87400.0, 2300, 0.105),
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["rule_id"] == "yoy_comp").sum() == 0


def test_yoy_comp_above_threshold_fires(
    sample_dim_stores_df, detection_rules_config
):
    """Prior 50000, current 100000: ratio 2.0 is above ratio_upper."""
    rows = [
        _metric_row(date(2024, 6, 15), 1, 50000.0, 1316, 0.105),
        _metric_row(date(2025, 6, 14), 1, 100000.0, 2632, 0.105),
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flags = result[result["rule_id"] == "yoy_comp"]
    assert len(flags) == 1
    assert flags["actual_value"].iloc[0] == pytest.approx(2.0)


# ==============================================================================
# department_coverage
# ==============================================================================


def test_department_coverage_ten_distinct_departments_no_flag(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A store-day with ten distinct departments is well-formed."""
    dept = _dept_df(_ten_departments(date(2024, 6, 15), 1))
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=dept, promotions_df=_promos(),
    )
    assert (result["rule_id"] == "department_coverage").sum() == 0


def test_department_coverage_missing_department_fires_warning(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Nine rows, department 10 absent, fires one warning flag."""
    rows = [_dept_row(date(2024, 6, 15), 1, dept_id) for dept_id in range(1, 10)]
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    flags = result[result["rule_id"] == "department_coverage"]
    assert len(flags) == 1
    flag = flags.iloc[0]
    assert flag["store_id"] == 1
    assert flag["actual_value"] == 9.0
    assert flag["expected_low"] == 10.0
    assert flag["expected_high"] == 10.0
    assert flag["distance_from_band"] == 1.0
    assert flag["severity_level"] == "warning"


def test_department_coverage_duplicate_department_fires_warning(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Eleven rows, department 3 repeated, fires one warning flag."""
    rows = _ten_departments(date(2024, 6, 15), 1)
    rows.append(_dept_row(date(2024, 6, 15), 1, 3))
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    flags = result[result["rule_id"] == "department_coverage"]
    assert len(flags) == 1
    flag = flags.iloc[0]
    assert flag["actual_value"] == 11.0
    assert flag["distance_from_band"] == 1.0
    assert flag["severity_level"] == "warning"


def test_department_coverage_duplicate_with_expected_count_still_fires(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Ten rows, but department 7 is missing and department 3 is doubled:
    the count matches expected while the shape is still wrong, so the
    duplicate condition alone fires the flag."""
    rows = [
        _dept_row(date(2024, 6, 15), 1, d)
        for d in (1, 2, 3, 3, 4, 5, 6, 8, 9, 10)
    ]
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    flags = result[result["rule_id"] == "department_coverage"]
    assert len(flags) == 1
    assert flags.iloc[0]["actual_value"] == 10.0
    assert flags.iloc[0]["distance_from_band"] == 0.0


def test_department_coverage_detect_duplicates_disabled_ignores_duplicate(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """With detect_duplicates off, a duplicate at the expected count does
    not fire."""
    cfg = detection_rules_config.copy()
    cfg["rules"] = {k: v.copy() for k, v in cfg["rules"].items()}
    cfg["rules"]["department_coverage"]["detect_duplicates"] = False
    rows = [
        _dept_row(date(2024, 6, 15), 1, d)
        for d in (1, 2, 3, 3, 4, 5, 6, 8, 9, 10)
    ]
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, cfg,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert (result["rule_id"] == "department_coverage").sum() == 0


def test_department_coverage_skipped_without_department_frame(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """With no department frame supplied the structural rule contributes
    nothing to the flags output."""
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
    )
    assert (result["rule_id"] == "department_coverage").sum() == 0


def test_department_coverage_disabled_produces_no_flags(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A rule with enabled: false must never emit a flag even when the
    department frame contains a clear irregularity."""
    cfg = detection_rules_config.copy()
    cfg["rules"] = {k: v.copy() for k, v in cfg["rules"].items()}
    cfg["rules"]["department_coverage"]["enabled"] = False
    rows = [_dept_row(date(2024, 6, 15), 1, dept_id) for dept_id in range(1, 10)]
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, cfg,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert (result["rule_id"] == "department_coverage").sum() == 0


def test_department_coverage_flags_only_offending_store_days(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Across four store-days only the two irregular ones fire."""
    d1, d2 = date(2024, 6, 15), date(2024, 6, 16)
    rows: list[dict] = []
    rows += _ten_departments(d1, 1)                              # clean
    rows += [_dept_row(d1, 2, dept) for dept in range(1, 10)]    # 9: missing
    rows += _ten_departments(d2, 1)
    rows.append(_dept_row(d2, 1, 5))                             # 11: duplicate
    rows += _ten_departments(d2, 2)                              # clean
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    flags = result[result["rule_id"] == "department_coverage"]
    fired = set(zip(flags["date"], flags["store_id"].astype(int)))
    assert fired == {(d1, 2), (d2, 1)}


def test_department_coverage_output_matches_anomaly_flag_schema(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Structural flags carry the same schema and vocabulary as band flags."""
    rows = [_dept_row(date(2024, 6, 15), 1, dept_id) for dept_id in range(1, 10)]
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert tuple(result.columns) == ANOMALY_FLAG_COLUMNS
    flags = result[result["rule_id"] == "department_coverage"]
    assert set(flags["rule_id"]).issubset(set(RULE_IDS))
    assert set(flags["severity_level"]).issubset(set(SEVERITY_LEVELS))
    assert (flags["severity_score"] == 1.0).all()


# ==============================================================================
# gross_margin_band
# ==============================================================================


D_MARGIN = date(2024, 6, 15)

# Hand-picked bands for the margin tests, independent of the tuned YAML:
# regular [0.285, 0.485], promotion [-0.100, 0.500].
_REGULAR = {"center": 0.385, "half_width": 0.10}
_PROMOTION = {"center": 0.20, "half_width": 0.30}


def _margin_config(base: dict) -> dict:
    cfg = {"rules": {k: dict(v) for k, v in base["rules"].items()},
           "severity": dict(base["severity"])}
    cfg["rules"]["gross_margin_band"] = {
        "enabled": True, "regular": dict(_REGULAR), "promotion": dict(_PROMOTION),
    }
    return cfg


def _margin_flags(metrics, dim, cfg, dept_rows, promotions):
    result = detect_rules.run_all_rules(
        metrics, dim, cfg, department_metrics_df=_dept_df(dept_rows),
        promotions_df=promotions,
    )
    return result[result["rule_id"] == "gross_margin_band"]


def test_gross_margin_band_regular_row_uses_the_regular_band(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A department with no active promotion at a 0.20 margin is below the
    regular lower edge 0.285: one flag, edges and score from that band."""
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = 0.20
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows, _promos())
    assert len(flags) == 1
    flag = flags.iloc[0]
    assert flag["actual_value"] == pytest.approx(0.20)
    assert flag["expected_low"] == pytest.approx(0.285)
    assert flag["expected_high"] == pytest.approx(0.485)
    assert flag["distance_from_band"] == pytest.approx(0.085)
    assert flag["severity_score"] == pytest.approx(0.085 / 0.10)
    assert flag["severity_level"] == "info"


def test_gross_margin_band_promoted_row_inside_promotion_band_does_not_flag(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """The same 0.20 margin, and even a below-cost -0.05, on a department
    with an active promotion is a routine promotion: no flag."""
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = 0.20
    rows[5]["gross_margin_pct"] = -0.05
    promos = _promos((3, D_MARGIN, D_MARGIN), (6, date(2024, 6, 10), date(2024, 6, 20)))
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows, promos)
    assert len(flags) == 0


def test_gross_margin_band_promoted_row_below_promotion_band_flags(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """-0.25 under an active promotion is 0.15 below the promotion band's
    lower edge -0.10; the flag carries the promotion band."""
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = -0.25
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows,
                          _promos((3, D_MARGIN, D_MARGIN)))
    assert len(flags) == 1
    flag = flags.iloc[0]
    assert flag["expected_low"] == pytest.approx(-0.10)
    assert flag["expected_high"] == pytest.approx(0.50)
    assert flag["distance_from_band"] == pytest.approx(0.15)
    assert flag["severity_score"] == pytest.approx(0.15 / 0.30)


def test_gross_margin_band_promotion_matches_department_and_date_range(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A promotion for department 3 ending the day before does not cover
    the row, and a promotion for department 4 does not cover department 3."""
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = 0.20                     # department 3
    promos = _promos((3, date(2024, 6, 1), date(2024, 6, 14)), (4, D_MARGIN, D_MARGIN))
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows, promos)
    assert len(flags) == 1
    assert flags.iloc[0]["expected_low"] == pytest.approx(0.285)


def test_gross_margin_band_high_outlier_fires_warning(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """0.95 on a regular row: 0.465 above the upper edge 0.485, score 4.65,
    critical."""
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = 0.95
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows, _promos())
    assert len(flags) == 1
    assert flags.iloc[0]["distance_from_band"] == pytest.approx(0.465)
    assert flags.iloc[0]["severity_level"] == "critical"


def test_gross_margin_band_one_flag_per_store_day_picks_worst(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A regular row 0.05 below its band and a promoted row 0.10 above its
    band: one flag, carrying the promoted row (larger distance) and its
    band's edges."""
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = 0.235      # regular, 0.05 below 0.285
    rows[7]["gross_margin_pct"] = 0.60       # promoted, 0.10 above 0.50
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows,
                          _promos((8, D_MARGIN, D_MARGIN)))
    assert len(flags) == 1
    assert flags.iloc[0]["actual_value"] == pytest.approx(0.60)
    assert flags.iloc[0]["expected_high"] == pytest.approx(0.50)


def test_gross_margin_band_without_promotions_frame_raises(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Without promotions every row would be judged against the regular
    band and routine promotions would flag, so detection refuses."""
    with pytest.raises(DetectionInputError) as excinfo:
        detect_rules.run_all_rules(
            sample_metrics_df, sample_dim_stores_df,
            _margin_config(detection_rules_config),
            department_metrics_df=_dept_df(_ten_departments(D_MARGIN, 1)),
        )
    assert "promotions" in str(excinfo.value)


def test_gross_margin_band_skipped_without_department_frame(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """With no department frame the department rules contribute nothing."""
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
    )
    assert (result["rule_id"] == "gross_margin_band").sum() == 0


def test_load_rules_config_requires_both_margin_bands(tmp_path):
    path = _config_with(
        tmp_path,
        "  gross_margin_band:\n"
        "    enabled: true\n"
        "    regular: { center: 0.38, half_width: 0.1 }",
    )
    with pytest.raises(DetectionConfigError) as excinfo:
        detect_rules.load_rules_config(path)
    assert excinfo.value.context["missing_keys"] == ["promotion"]


# ==============================================================================
# department_reconciliation
# ==============================================================================


def _balanced_departments(d: date, store_id: int, store_total: float) -> list[dict]:
    """Ten department rows whose net_sales sum exactly to ``store_total``."""
    rows = _ten_departments(d, store_id)
    share = store_total / len(rows)
    for r in rows:
        r["net_sales"] = share
    return rows


# sample_metrics_df sets every store-day to base_daily_revenue * 0.92;
# store 1's base is 95000, so its 2024-06-15 total_sales is 87400.0.
_STORE_1_TOTAL = 95000.0 * 0.92


def test_department_reconciliation_balanced_no_flag(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """Department net_sales that sum to the store total leave the store-day
    clean.

    Business-correctness: ten departments of 8740.0 sum to 87400.0, which
    equals store 1's store-day total_sales, so the residual is zero and no
    reconciliation flag is emitted.
    """
    rows = _balanced_departments(date(2024, 6, 15), 1, _STORE_1_TOTAL)
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert (result["rule_id"] == "department_reconciliation").sum() == 0


def test_department_reconciliation_mismatch_beyond_tolerance_fires(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A $100 break between the department sum and the store total fires one
    flag with the residual carried as the distance.

    Business-correctness: adding 100.0 to one department makes the
    department sum 87500.0 against a store total of 87400.0, a residual of
    100.0, well past the $1.00 tolerance. actual_value carries the
    department sum, expected_low/high the store total, and severity is the
    structural fixed warning.
    """
    rows = _balanced_departments(date(2024, 6, 15), 1, _STORE_1_TOTAL)
    rows[0]["net_sales"] += 100.0
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    flags = result[result["rule_id"] == "department_reconciliation"]
    assert len(flags) == 1
    flag = flags.iloc[0]
    assert flag["store_id"] == 1
    assert flag["actual_value"] == pytest.approx(_STORE_1_TOTAL + 100.0)
    assert flag["expected_low"] == pytest.approx(_STORE_1_TOTAL)
    assert flag["expected_high"] == pytest.approx(_STORE_1_TOTAL)
    assert flag["distance_from_band"] == pytest.approx(100.0)
    assert flag["severity_score"] == pytest.approx(1.0)
    assert flag["severity_level"] == "warning"


def test_department_reconciliation_within_tolerance_no_flag(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A sub-dollar residual is absorbed by the tolerance.

    Business-correctness: a 0.50 break (below the $1.00 tolerance) is the
    kind of rounding the rule must ignore, so no flag is emitted.
    """
    rows = _balanced_departments(date(2024, 6, 15), 1, _STORE_1_TOTAL)
    rows[0]["net_sales"] += 0.50
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert (result["rule_id"] == "department_reconciliation").sum() == 0


def _reconciliation_and_coverage(result) -> tuple[int, int]:
    rules = result["rule_id"]
    return (
        int((rules == "department_reconciliation").sum()),
        int((rules == "department_coverage").sum()),
    )


def test_exact_duplicate_row_is_flagged_by_coverage_only(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """An exact duplicate department row is one fault, flagged once.

    Business-correctness: the sim repeats a department row exactly (every
    column equal). department_coverage flags the eleventh row; the
    reconciliation counts the repeated row once, so the department sum
    still equals the store total and no second flag is raised.
    """
    rows = _balanced_departments(date(2024, 6, 15), 1, _STORE_1_TOTAL)
    rows.append(dict(rows[3]))
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert _reconciliation_and_coverage(result) == (0, 1)


def test_exact_duplicate_with_a_breach_still_fires_reconciliation(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A duplicate row does not hide an integrity breach on the same day.

    Business-correctness: with one row repeated exactly and another
    department off by $100, the sum over distinct rows is still $100 from
    the store total, so both rules fire.
    """
    rows = _balanced_departments(date(2024, 6, 15), 1, _STORE_1_TOTAL)
    rows[0]["net_sales"] += 100.0
    rows.append(dict(rows[3]))
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert _reconciliation_and_coverage(result) == (1, 1)
    flag = result[result["rule_id"] == "department_reconciliation"].iloc[0]
    assert flag["distance_from_band"] == pytest.approx(100.0)


def test_repeated_department_with_different_values_still_fires(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """A second row for a department that differs in any value is not an
    exact duplicate, so both rows count and the sum breaks.

    Business-correctness: the repeat carries its own net_sales of 8740.0
    plus one unit sold, so it is kept and the department sum runs $8,740
    over the store total.
    """
    rows = _balanced_departments(date(2024, 6, 15), 1, _STORE_1_TOTAL)
    repeat = dict(rows[3])
    repeat["units_sold"] += 1
    rows.append(repeat)
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
        department_metrics_df=_dept_df(rows), promotions_df=_promos(),
    )
    assert _reconciliation_and_coverage(result) == (1, 1)
    flag = result[result["rule_id"] == "department_reconciliation"].iloc[0]
    assert flag["distance_from_band"] == pytest.approx(_STORE_1_TOTAL / 10)


def test_department_reconciliation_skipped_without_department_frame(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config
):
    """With no department frame the cross-grain rule contributes nothing.

    Ceremony: confirms the skip path raises nothing and emits no flag.
    """
    result = detect_rules.run_all_rules(
        sample_metrics_df, sample_dim_stores_df, detection_rules_config,
    )
    assert (result["rule_id"] == "department_reconciliation").sum() == 0


# ==============================================================================
# severity scoring math
# ==============================================================================


def test_severity_score_equals_distance_over_band_half_width(
    sample_dim_stores_df, detection_rules_config
):
    # revenue_band: 8000 below the lower edge scores 8000 / half_width,
    # with half_width half the distance between the two edges.
    low, _, half_width = _revenue_edges(detection_rules_config)
    rows = [_metric_row(date(2024, 6, 15), 1, low - 8000.0, 789, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    flag = result[result["rule_id"] == "revenue_band"].iloc[0]
    assert flag["distance_from_band"] == pytest.approx(8000.0)
    assert flag["severity_score"] == pytest.approx(8000.0 / half_width)
    assert flag["severity_level"] == "info"


def test_distance_from_band_always_nonneg(
    sample_dim_stores_df, detection_rules_config
):
    rows = [
        _metric_row(date(2024, 6, 15), 1, 10000.0, 263, 0.50),  # below revenue, above labor
        _metric_row(date(2024, 6, 15), 4, 200000.0, 7142, 0.115),  # above revenue
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert (result["distance_from_band"] >= 0).all()


def test_severity_levels_in_canonical_set(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 1, 10000.0, 263, 0.50)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert set(result["severity_level"]).issubset(set(SEVERITY_LEVELS))


def test_rule_ids_in_canonical_set(
    sample_dim_stores_df, detection_rules_config
):
    rows = [_metric_row(date(2024, 6, 15), 1, 10000.0, 263, 0.50)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config
    )
    assert set(result["rule_id"]).issubset(set(RULE_IDS))


# ==============================================================================
# revenue_zscore_28d
# ==============================================================================


def _zscore_dim_stores(store_ids: list[int], base: float = 1000.0) -> pd.DataFrame:
    """dim_stores covering ``store_ids`` with a uniform ``base_daily_revenue``.

    The base is chosen by the caller so the static `revenue_band` rule
    does not fire on the synthetic z-score data; the z-score tests
    further disable the other rules through ``_only_zscore_config`` so
    only the rule under test contributes flags.
    """
    return pd.DataFrame({
        "store_id": pd.Series(store_ids, dtype=np.int64),
        "base_daily_revenue": [base] * len(store_ids),
        "trade_area_profile": ["suburban-family"] * len(store_ids),
    })


def _only_zscore_config(detection_rules_config: dict) -> dict:
    """Deep-copy the config with every rule but `revenue_zscore_28d` disabled."""
    cfg = {**detection_rules_config}
    cfg["rules"] = {k: dict(v) for k, v in cfg["rules"].items()}
    for rule_id, rule_cfg in cfg["rules"].items():
        rule_cfg["enabled"] = rule_id == "revenue_zscore_28d"
    return cfg


def _zscore_rows(
    store_id: int, sales: list[float], start: date = date(2024, 1, 1),
) -> list[dict]:
    """One synthetic store_daily_metrics row per consecutive day starting
    at ``start``. Non-sales fields are filler; the z-score rule reads
    only `date`, `store_id`, and `total_sales`."""
    return [
        {
            "date": start + timedelta(days=i),
            "store_id": store_id,
            "total_sales": v,
            "transaction_count": 50,
            "avg_basket_size": v / 50.0 if v else 0.0,
            "labor_cost_pct": 0.105,
        }
        for i, v in enumerate(sales)
    ]


def _alternating_with_target(
    center: float, half: float, target_z: float,
) -> tuple[list[float], float, float]:
    """Build a 60-day alternating-value series whose final day sits at
    ``target_z`` stddevs from the prior 28-day rolling mean.

    The whole series alternates ``center - half`` / ``center + half`` so
    every interior rolling window is the same (mean=center, std stable),
    and the resulting per-row |z| for non-final days stays under the
    rule's trigger threshold; only the final day fires.
    Returns the sales list along with the expected mean and stddev for
    the final day's window so the test can hand-check the flag's
    `expected_low`, `expected_high`, and `severity_score`.

    The target is nudged by ``1e-9 * sign(target_z) * stddev`` so the
    computed z lands at or just past ``target_z`` after the
    subtract-then-divide round-trip (`mean + 3*std` then `(x - mean) /
    std` would otherwise yield 2.9999999... at the exact 3.0 boundary
    and bucket-flip into ``info``).
    """
    pattern = [center - half if i % 2 == 0 else center + half for i in range(60)]
    window = pattern[31:59]
    expected_mean = float(np.mean(window))
    expected_std = float(np.std(window, ddof=1))
    nudge = (1.0 if target_z >= 0 else -1.0) * 1e-9
    pattern[59] = expected_mean + (target_z + nudge) * expected_std
    return pattern, expected_mean, expected_std


class TestRevenueZscore28d:
    """Business-correctness tests for the rolling z-score rule.

    Each test computes its expected value(s) from the synthetic input
    (rolling mean, rolling stddev, z-score) and asserts the rule's
    output against that hand-derived expectation. Severity bucket
    boundaries (threshold / 3 / 4) are pinned by their own test.
    """

    def test_exactly_three_stddevs_fires_warning_with_score_three(
        self, detection_rules_config,
    ):
        """A day whose value sits exactly 3 stddevs above the trailing
        28-day mean fires one warning flag with severity_score 3.0 and
        expected_low/high equal to that hand-computed mean.

        Business-correctness: rolling mean and stddev are computed in
        the test from the prior 28 alternating-value rows, so the
        expected score is hand-derived and not snapshotted.
        """
        sales, expected_mean, expected_std = _alternating_with_target(
            center=1000.0, half=100.0, target_z=3.0,
        )
        target = sales[-1]
        rows = _zscore_rows(1, sales)
        cfg = _only_zscore_config(detection_rules_config)

        result = detect_rules.run_all_rules(
            _metrics_df(rows), _zscore_dim_stores([1]), cfg,
        )

        z_flags = result[result["rule_id"] == "revenue_zscore_28d"]
        assert len(z_flags) == 1
        flag = z_flags.iloc[0]
        assert flag["severity_level"] == "warning"
        assert round(float(flag["severity_score"]), 2) == 3.0
        assert flag["expected_low"] == pytest.approx(expected_mean)
        assert flag["expected_high"] == pytest.approx(expected_mean)
        assert flag["actual_value"] == pytest.approx(target)
        assert flag["distance_from_band"] == pytest.approx(
            abs(target - expected_mean)
        )

    def test_insufficient_history_skipped(self, detection_rules_config):
        """A 14-row store fires nothing: day 14 has only 13 prior rows,
        below the 14-prior-day minimum the rule documents.

        Business-correctness: 13 < 14, so the rolling window is below
        min_periods, so the row's rolling mean is NaN and the rule has no
        baseline to compare against and emits no flag.
        """
        sales = [1000.0] * 13 + [100000.0]  # day 14 wildly anomalous
        rows = _zscore_rows(1, sales)
        cfg = _only_zscore_config(detection_rules_config)

        result = detect_rules.run_all_rules(
            _metrics_df(rows), _zscore_dim_stores([1]), cfg,
        )

        assert (result["rule_id"] == "revenue_zscore_28d").sum() == 0

    def test_zero_stddev_history_skipped(self, detection_rules_config):
        """A flat 28-day history followed by a different value on day
        29 fires nothing; z-score is undefined when the prior stddev
        is zero, and the rule guards against the divide-by-zero rather
        than emitting an infinite-severity flag.
        """
        sales = [500.0] * 28 + [9999.0]
        rows = _zscore_rows(1, sales)
        cfg = _only_zscore_config(detection_rules_config)

        result = detect_rules.run_all_rules(
            _metrics_df(rows), _zscore_dim_stores([1]), cfg,
        )

        assert (result["rule_id"] == "revenue_zscore_28d").sum() == 0

    def test_per_store_independent_baselines(self, detection_rules_config):
        """Two stores with independently anomalous final days each fire
        one flag, and each flag's expected baseline matches that
        store's own rolling history, not the other's.

        Business-correctness: per-store rolling mean and stddev are
        recomputed in the test from each store's own prior window, so
        the expected_value asserts independence rather than just
        flag count.
        """
        sales_a, mean_a, _ = _alternating_with_target(
            center=1000.0, half=100.0, target_z=3.5,
        )
        sales_b, mean_b, _ = _alternating_with_target(
            center=500.0, half=50.0, target_z=-3.5,
        )

        rows_a = _zscore_rows(1, sales_a)
        rows_b = _zscore_rows(2, sales_b)
        cfg = _only_zscore_config(detection_rules_config)

        result = detect_rules.run_all_rules(
            _metrics_df(rows_a + rows_b),
            _zscore_dim_stores([1, 2]),
            cfg,
        )

        z_flags = result[result["rule_id"] == "revenue_zscore_28d"]
        assert len(z_flags) == 2

        flag_a = z_flags[z_flags["store_id"] == 1].iloc[0]
        flag_b = z_flags[z_flags["store_id"] == 2].iloc[0]
        assert flag_a["expected_low"] == pytest.approx(mean_a)
        assert flag_b["expected_low"] == pytest.approx(mean_b)
        assert flag_a["expected_low"] != pytest.approx(flag_b["expected_low"])

    @pytest.mark.parametrize(
        "z_multiple, expected_severity",
        [(2.6, "info"), (3.5, "warning"), (4.5, "critical")],
    )
    def test_severity_bucket_boundaries(
        self, detection_rules_config, z_multiple, expected_severity,
    ):
        """The threshold / 3 / 4 cutoffs each land in the right bucket.

        Business-correctness: target is computed as
        `mean + z_multiple * stddev` and the rule's reported severity
        is compared against the bucket the cutoff lookup defines.
        """
        sales, _, _ = _alternating_with_target(
            center=1000.0, half=100.0, target_z=z_multiple,
        )
        rows = _zscore_rows(1, sales)
        cfg = _only_zscore_config(detection_rules_config)

        result = detect_rules.run_all_rules(
            _metrics_df(rows), _zscore_dim_stores([1]), cfg,
        )

        z_flags = result[result["rule_id"] == "revenue_zscore_28d"]
        assert len(z_flags) == 1
        assert z_flags.iloc[0]["severity_level"] == expected_severity
        assert float(z_flags.iloc[0]["severity_score"]) == pytest.approx(
            z_multiple, abs=1e-6
        )


# ==============================================================================
# Band semantics every band rule shares
# ==============================================================================


@pytest.mark.parametrize("edge", [0, 1])
def test_a_value_exactly_on_a_band_edge_is_inside_the_band(
    sample_dim_stores_df, detection_rules_config, edge,
):
    """Bands are closed intervals: a store-day at exactly the lower or the
    upper edge does not fire."""
    actual = _revenue_edges(detection_rules_config)[edge]
    rows = [_metric_row(date(2024, 6, 15), 1, actual, 2300, 0.105)]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config,
    )
    assert (result["rule_id"] == "revenue_band").sum() == 0


def test_a_zero_width_band_scores_infinite_and_is_critical(
    sample_dim_stores_df, detection_rules_config,
):
    """A band of width 0 has no half-width to measure in, so any miss is
    as far out as it gets."""
    cfg = {"rules": {k: dict(v) for k, v in detection_rules_config["rules"].items()},
           "severity": dict(detection_rules_config["severity"])}
    cfg["rules"]["labor_pct_band"] = {
        "enabled": True,
        "bands_by_profile": {
            p: {"center": 0.11, "half_width_pp": 0.0}
            for p in ("suburban-family", "urban-dense", "value-market")
        },
    }
    rows = [_metric_row(date(2024, 6, 15), 1, 87400.0, 2300, 0.1101)]
    result = detect_rules.run_all_rules(_metrics_df(rows), sample_dim_stores_df, cfg)
    flag = result[result["rule_id"] == "labor_pct_band"].iloc[0]
    assert flag["severity_score"] == float("inf")
    assert flag["severity_level"] == "critical"


def test_flags_of_several_store_days_keep_each_rows_own_values(
    sample_dim_stores_df, detection_rules_config,
):
    """Two stores with different bases and profiles out of band on the
    same day: each flag carries its own store's band, not a neighbour's."""
    rows = [
        _metric_row(date(2024, 6, 15), 1, 95000.0 * 0.5, 1250, 0.105),
        _metric_row(date(2024, 6, 15), 8, 52000.0 * 0.5, 800, 0.126),
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config,
    )
    flags = result[result["rule_id"] == "revenue_band"].set_index("store_id")
    ratio_lower = detection_rules_config["rules"]["revenue_band"]["ratio_lower"]
    assert flags.loc[1, "expected_low"] == 95000.0 * ratio_lower
    assert flags.loc[8, "expected_low"] == 52000.0 * ratio_lower


def test_yoy_comp_skips_a_prior_year_day_with_no_sales(
    sample_dim_stores_df, detection_rules_config,
):
    """A ratio against zero sales is undefined, so the day is not judged."""
    day = date(2025, 6, 14)
    rows = [
        _metric_row(day - timedelta(days=364), 1, 0.0, 0, float("nan")),
        _metric_row(day, 1, 87400.0, 2300, 0.105),
    ]
    result = detect_rules.run_all_rules(
        _metrics_df(rows), sample_dim_stores_df, detection_rules_config,
    )
    assert (result["rule_id"] == "yoy_comp").sum() == 0


def test_gross_margin_band_tie_carries_the_first_department_in_frame_order(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config,
):
    """Two departments exactly as far outside the band, one below and one
    above (binary fractions, so the distances are equal to the bit): the
    flag carries the one that comes first in the frame."""
    cfg = _margin_config(detection_rules_config)
    cfg["rules"]["gross_margin_band"]["regular"] = {"center": 0.5, "half_width": 0.25}
    for first, second in ((0.875, 0.125), (0.125, 0.875)):
        rows = _ten_departments(D_MARGIN, 1)
        rows[3]["gross_margin_pct"] = first
        rows[6]["gross_margin_pct"] = second
        flags = _margin_flags(sample_metrics_df, sample_dim_stores_df, cfg, rows, _promos())
        assert len(flags) == 1
        assert flags.iloc[0]["actual_value"] == first
        assert flags.iloc[0]["distance_from_band"] == 0.125


def test_gross_margin_band_ignores_a_missing_margin(
    sample_metrics_df, sample_dim_stores_df, detection_rules_config,
):
    rows = _ten_departments(D_MARGIN, 1)
    rows[2]["gross_margin_pct"] = float("nan")
    flags = _margin_flags(sample_metrics_df, sample_dim_stores_df,
                          _margin_config(detection_rules_config), rows, _promos())
    assert len(flags) == 0
