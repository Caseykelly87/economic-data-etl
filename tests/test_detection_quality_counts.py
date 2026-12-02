"""The committed detection_quality.json describes the committed flags.

For every rule, scored or unscored, the store-days the training figures
report equal the distinct store-days that rule fired on in
anomaly_flags.parquet, and a rule with no flags reports 0.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.schemas import RULE_IDS

CANONICAL = Path(__file__).resolve().parent.parent / "data" / "processed" / "canonical"


def _reported(report: dict) -> dict[str, int]:
    out = {}
    for group in ("scored_rules", "unscored_rules"):
        for rule_id, figures in report[group].items():
            out[rule_id] = figures["flagged_store_days"]
    return out


def _observed(flags: pd.DataFrame) -> dict[str, int]:
    counts = flags.drop_duplicates(["date", "store_id", "rule_id"]).groupby("rule_id").size()
    return {rule_id: int(counts.get(rule_id, 0)) for rule_id in RULE_IDS}


def test_training_figures_match_the_committed_flags_rule_by_rule():
    report = json.loads((CANONICAL / "detection_quality.json").read_text(encoding="utf-8"))
    flags = pd.read_parquet(CANONICAL / "anomaly_flags.parquet")
    assert _reported(report) == _observed(flags)


def test_a_rule_with_no_flags_is_compared_as_zero():
    """The comparison must not fail, or pass, just because a rule never
    fired and so has no row in the flags."""
    flags = pd.DataFrame({"date": [], "store_id": [], "rule_id": []})
    assert _observed(flags) == {rule_id: 0 for rule_id in RULE_IDS}
    report = {
        "scored_rules": {"department_coverage": {"flagged_store_days": 0}},
        "unscored_rules": {r: {"flagged_store_days": 0} for r in RULE_IDS
                           if r != "department_coverage"},
    }
    assert _reported(report) == _observed(flags)
