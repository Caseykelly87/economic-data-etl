"""Each chain is judged by thresholds fitted on its own clean store-days.

config/detection_rules.yaml was fitted on the 8-store reference chain. A
chain with a fit of its own keeps it in config/chains/<chain>/, with the
same rules and the same shape, so only the fitted values differ.
"""

from __future__ import annotations

from pathlib import Path

import yaml

from src.detect_rules import (
    DEFAULT_RULES_PATH,
    load_rules_config,
    rule_periods,
    rules_path_for_chain,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
KNOT_SHORE = REPO_ROOT / "config" / "chains" / "knot-shore" / "detection_rules.yaml"


def test_a_chain_with_its_own_fit_gets_its_own_rules():
    assert rules_path_for_chain("knot-shore") == KNOT_SHORE


def test_any_other_chain_gets_the_reference_rules(tmp_path):
    assert rules_path_for_chain("reference-8") == DEFAULT_RULES_PATH
    assert rules_path_for_chain(None) == DEFAULT_RULES_PATH
    assert rules_path_for_chain("a-chain-without-a-fit") == DEFAULT_RULES_PATH
    (tmp_path / "chains" / "mine").mkdir(parents=True)
    (tmp_path / "chains" / "mine" / "detection_rules.yaml").write_text("{}", encoding="utf-8")
    assert rules_path_for_chain("mine", tmp_path) == tmp_path / "chains" / "mine" / \
        "detection_rules.yaml"


def _shape(node: object) -> object:
    """The keys of a config, all the way down, without the values."""
    if isinstance(node, dict):
        return {k: _shape(v) for k, v in node.items()}
    if isinstance(node, list):
        return [_shape(v) for v in node]
    return None


def test_the_knot_shore_rules_have_the_reference_rules_shape():
    reference = yaml.safe_load(DEFAULT_RULES_PATH.read_text(encoding="utf-8"))
    knot_shore = yaml.safe_load(KNOT_SHORE.read_text(encoding="utf-8"))
    assert _shape(knot_shore) == _shape(reference)


def test_the_knot_shore_rules_load_and_band_every_profile_in_every_period():
    reference = load_rules_config(DEFAULT_RULES_PATH)["rules"]
    config = load_rules_config(KNOT_SHORE)
    for period in rule_periods(config):
        for rule_id in ("labor_pct_band", "avg_ticket_band"):
            profiles = set(reference[rule_id]["bands_by_profile"])
            assert set(period.rules[rule_id]["bands_by_profile"]) == profiles
