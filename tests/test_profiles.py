"""config/profiles/trade_area_profiles.csv sets the order the dashboard
lists trade areas in. The warehouse reads it as a dbt seed.

It is not a list of allowed profiles: a chain's rules file declares the
profiles it has bands for, and a profile missing from this file sorts
after the listed ones (warehouse/models/marts/dashboard_summary.sql).
"""

from __future__ import annotations

import csv
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
PROFILES_CSV = REPO_ROOT / "config" / "profiles" / "trade_area_profiles.csv"


def _rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def test_each_profile_is_listed_once_with_a_distinct_display_order():
    rows = _rows(PROFILES_CSV)
    names = [r["trade_area_profile"] for r in rows]
    orders = [int(r["display_order"]) for r in rows]
    assert len(names) == len(set(names))
    assert len(orders) == len(set(orders))


def test_the_warehouse_reads_the_same_file_as_a_seed():
    project = yaml.safe_load((REPO_ROOT / "warehouse" / "dbt_project.yml").read_text())
    seed_dirs = [(REPO_ROOT / "warehouse" / p).resolve() for p in project["seed-paths"]]
    assert PROFILES_CSV.parent.resolve() in seed_dirs
