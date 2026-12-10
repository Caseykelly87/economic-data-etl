"""The simulator's chain output, as the ETL must read it.

The simulator reads its stores from a chain file. Its dimension names a
store's street and subdivision (no house number), its region and an
optional close date; a chain with no places file leaves the store's city,
ZIP and county empty. Its manifest names the chain and the SHA-256 of the
chain file. These tests state what the ETL keeps from that output.
"""

from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from src import sim_cli, sim_ingest
from src.exceptions import SchemaValidationError
from src.grocery_load import dim_stores_records
from src.schemas import DIM_STORES_FULL_COLUMNS

SIM_COLUMNS = (
    "store_id", "store_name", "street", "subdivision", "city", "zip", "county_fips",
    "trade_area_profile", "sqft", "open_date", "base_daily_revenue", "close_date", "region",
)


def test_the_store_dimension_keeps_the_simulators_columns_in_its_order():
    assert DIM_STORES_FULL_COLUMNS == SIM_COLUMNS
    assert "address" not in DIM_STORES_FULL_COLUMNS


def test_the_written_dimension_has_street_subdivision_region_and_close_date(
    tmp_path, sim_happy_root,
):
    assert sim_cli.main(["--input-root", str(sim_happy_root), "--output-dir", str(tmp_path)]) == 0
    dim = pd.read_parquet(tmp_path / sim_cli.DIM_STORES_OUTPUT_FILENAME)
    assert tuple(dim.columns) == SIM_COLUMNS
    first = dim.iloc[0]
    assert first["street"] == "Manchester Rd"
    assert first["subdivision"] == "Kirkwood"
    assert first["region"] == "St. Louis County West"
    assert dim["close_date"].isna().all()


def _write_dimension(root: Path, rows: list[dict]) -> Path:
    (root / "dimensions").mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=list(SIM_COLUMNS)).to_csv(
        root / "dimensions" / "dim_stores.csv", index=False,
    )
    return root


def _store(store_id: int, **overrides: object) -> dict:
    row: dict = {
        "store_id": store_id, "store_name": f"Store {store_id}", "street": None,
        "subdivision": None, "city": None, "zip": None, "county_fips": None,
        "trade_area_profile": "urban-dense", "sqft": 30000, "open_date": "2024-01-01",
        "base_daily_revenue": 60000.0, "close_date": None, "region": None,
    }
    row.update(overrides)
    return row


def test_a_chain_without_places_lands_with_empty_city_zip_and_county(tmp_path):
    root = _write_dimension(tmp_path, [_store(1), _store(2)])
    frame = sim_cli.build_dim_stores_frame(sim_ingest.load_dim_stores(root))
    records = dim_stores_records(frame)
    assert [r["store_name"] for r in records] == ["Store 1", "Store 2"]
    for record in records:
        assert record["city"] is None
        assert record["zip"] is None
        assert record["county_fips"] is None
        assert record["close_date"] is None


def test_codes_are_padded_text_even_when_some_stores_have_no_place(tmp_path):
    """One store with a place and one without: pandas reads the ZIP column
    as floats with a gap. The landed code is still five digits, not
    "63122.0"."""
    root = _write_dimension(tmp_path, [
        _store(1, city="Kirkwood", zip=63122, county_fips=29189),
        _store(2),
    ])
    records = dim_stores_records(sim_cli.build_dim_stores_frame(sim_ingest.load_dim_stores(root)))
    assert (records[0]["zip"], records[0]["county_fips"]) == ("63122", "29189")
    assert (records[1]["zip"], records[1]["county_fips"]) == (None, None)


def test_open_and_close_dates_land_as_dates(tmp_path):
    root = _write_dimension(tmp_path, [
        _store(1, open_date="2024-04-22", close_date="2025-06-30"),
        _store(2, open_date="2024-01-01"),
    ])
    records = dim_stores_records(sim_cli.build_dim_stores_frame(sim_ingest.load_dim_stores(root)))
    assert records[0]["open_date"] == date(2024, 4, 22)
    assert records[0]["close_date"] == date(2025, 6, 30)
    assert records[1]["close_date"] is None


def test_a_store_that_closes_on_or_before_it_opens_is_refused(tmp_path):
    root = _write_dimension(tmp_path, [_store(1, open_date="2024-04-22", close_date="2024-04-22")])
    with pytest.raises(SchemaValidationError) as excinfo:
        sim_ingest.load_dim_stores(root)
    assert excinfo.value.context["store_id"] == 1


def test_a_store_without_an_open_date_is_refused(tmp_path):
    """Validation and the marts decide on which dates a store must have
    rows from its open date, so a store without one cannot be checked."""
    root = _write_dimension(tmp_path, [_store(1, open_date=None)])
    with pytest.raises(SchemaValidationError) as excinfo:
        sim_ingest.load_dim_stores(root)
    assert "open_date" in str(excinfo.value)


# ---------------------------------------------------------------------------
# manifest.json
# ---------------------------------------------------------------------------


def _with_manifest(tmp_path: Path, sim_happy_root: Path, manifest: dict | None) -> Path:
    root = tmp_path / "output"
    shutil.copytree(sim_happy_root, root)
    if manifest is not None:
        (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


def test_the_manifest_names_the_chain_and_its_definition(tmp_path, sim_happy_root):
    sha = "a" * 64
    root = _with_manifest(tmp_path, sim_happy_root, {
        "chain_id": "knot-shore", "chain_definition_sha256": sha, "global_seed": 42,
    })
    chain = sim_ingest.load_chain_identity(root)
    assert chain.chain_id == "knot-shore"
    assert chain.definition_sha256 == sha


def test_a_tree_without_a_manifest_or_chain_keys_has_no_chain(tmp_path, sim_happy_root):
    assert sim_ingest.load_chain_identity(_with_manifest(tmp_path / "a", sim_happy_root, None)) \
        == sim_ingest.ChainIdentity(None, None)
    older = _with_manifest(tmp_path / "b", sim_happy_root, {"global_seed": 42})
    assert sim_ingest.load_chain_identity(older) == sim_ingest.ChainIdentity(None, None)


@pytest.mark.parametrize("manifest", [
    {"chain_id": "Knot Shore", "chain_definition_sha256": "a" * 64},
    {"chain_id": "knot-shore", "chain_definition_sha256": "not-a-digest"},
    {"chain_id": 7, "chain_definition_sha256": None},
])
def test_a_manifest_with_a_malformed_chain_is_refused(tmp_path, sim_happy_root, manifest):
    root = _with_manifest(tmp_path, sim_happy_root, manifest)
    with pytest.raises(SchemaValidationError):
        sim_ingest.load_chain_identity(root)


def test_a_manifest_that_is_not_json_is_refused(tmp_path, sim_happy_root):
    root = _with_manifest(tmp_path, sim_happy_root, None)
    (root / "manifest.json").write_text("{not json", encoding="utf-8")
    with pytest.raises(SchemaValidationError):
        sim_ingest.load_chain_identity(root)
