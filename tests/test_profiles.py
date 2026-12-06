"""Trade area profiles come from one file, config/profiles/trade_area_profiles.csv.

The Python checks (the rules loader refuses a band for an unknown
profile) and the warehouse (stores must have a known profile; the
dashboard orders trade areas by it) read the same list, so adding a
profile is one row there plus its bands in the rules config.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
import yaml

from src import schemas
from src.detect_rules import load_rules_config
from src.exceptions import DetectionConfigError

REPO_ROOT = Path(__file__).resolve().parent.parent
PROFILES_CSV = REPO_ROOT / "config" / "profiles" / "trade_area_profiles.csv"
RULES = REPO_ROOT / "config" / "detection_rules.yaml"


def _rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def test_the_known_profiles_are_the_rows_of_the_profiles_file():
    names = [r["trade_area_profile"] for r in _rows(PROFILES_CSV)]
    assert schemas.KNOWN_PROFILES == frozenset(names)
    assert len(names) == len(set(names))


def test_each_profile_has_a_distinct_display_order():
    orders = [int(r["display_order"]) for r in _rows(PROFILES_CSV)]
    assert len(orders) == len(set(orders))


def test_the_warehouse_reads_the_same_file_as_a_seed():
    project = yaml.safe_load((REPO_ROOT / "warehouse" / "dbt_project.yml").read_text())
    seed_dirs = [(REPO_ROOT / "warehouse" / p).resolve() for p in project["seed-paths"]]
    assert PROFILES_CSV.parent.resolve() in seed_dirs


def test_a_profile_added_to_the_file_is_accepted_by_the_rules_loader(tmp_path):
    profiles = tmp_path / "trade_area_profiles.csv"
    profiles.write_text(
        PROFILES_CSV.read_text(encoding="utf-8") + "rural-market,9\n", encoding="utf-8",
    )
    rules = yaml.safe_load(RULES.read_text(encoding="utf-8"))
    for rule_id, band in (
        ("labor_pct_band", {"center": 0.12, "half_width_pp": 0.01}),
        ("avg_ticket_band", {"center": 30.0, "band_pct": 0.07}),
    ):
        rules["rules"][rule_id]["bands_by_profile"]["rural-market"] = band
        for revision in rules["revisions"]:
            revision["rules"][rule_id]["bands_by_profile"]["rural-market"] = band
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump(rules), encoding="utf-8")

    with pytest.raises(DetectionConfigError):
        load_rules_config(path)
    cfg = load_rules_config(path, known_profiles=schemas.load_known_profiles(profiles))
    assert "rural-market" in cfg["rules"]["labor_pct_band"]["bands_by_profile"]
