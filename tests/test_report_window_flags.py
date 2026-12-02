"""scripts/report_window_flags.py on the anomalous fixture (2024-06-15..17).

Store 4's labor share is pushed to 0.22 on 2024-06-16. Logged as an
injected anomaly, its flag is not a clean-day flag; unlogged, it is.
"""

from __future__ import annotations

import importlib.util
import sys
from datetime import date
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
_spec = importlib.util.spec_from_file_location(
    "report_window_flags", REPO_ROOT / "scripts" / "report_window_flags.py",
)
report_window_flags = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(report_window_flags)

from src.detect_rules import load_rules_config  # noqa: E402
from src.sim_cli import build_outputs  # noqa: E402
from src.sim_ingest import load_promotions  # noqa: E402

ROOT = REPO_ROOT / "tests" / "fixtures" / "sim_engine" / "anomalous" / "output"
DAY = date(2024, 6, 16)


def _run(log: pd.DataFrame, start: date = DAY, end: date = DAY) -> dict:
    out = build_outputs(ROOT)
    return report_window_flags.report(
        out["store_daily_metrics.parquet"], out["department_daily_metrics.parquet"],
        out["dim_stores.parquet"], load_promotions(ROOT / "promotions" / "promotions.csv"),
        log, load_rules_config(REPO_ROOT / "config" / "detection_rules.yaml"), start, end,
    )


def _log(*store_ids: int) -> pd.DataFrame:
    return pd.DataFrame({
        "date": [DAY] * len(store_ids), "store_id": list(store_ids),
        "department_id": [None] * len(store_ids),
        "anomaly_type": ["integrity_breach"] * len(store_ids),
    })


def test_flags_on_injected_store_days_are_not_clean_day_flags():
    unlabelled = _run(_log())
    labelled = _run(_log(4))
    assert unlabelled["clean_flags_by_rule"]["labor_pct_band"] == 1
    assert "labor_pct_band" not in labelled["clean_flags_by_rule"]
    assert labelled["clean_store_days"] == unlabelled["clean_store_days"] - 1 == 7


def test_counts_are_split_by_month_and_limited_to_the_window():
    result = _run(_log(), start=date(2024, 6, 17), end=date(2024, 6, 17))
    assert result["window"] == {"start": "2024-06-17", "end": "2024-06-17"}
    assert "labor_pct_band" not in result["clean_flags_by_rule"]
    month = _run(_log())["clean_flags_by_month"]
    assert set(month) == {"2024-06"}


def test_scored_rules_report_recall_against_the_window_log():
    result = _run(_log(4))
    reconciliation = result["scored_rules"]["department_reconciliation"]
    assert reconciliation["target_store_days"] == 1
    assert set(reconciliation) == {
        "target_store_days", "true_positives", "recall", "false_positives",
    }
