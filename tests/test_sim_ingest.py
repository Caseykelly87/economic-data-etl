"""Tests for src.sim_ingest: sim engine source adapter.

Exercises the tree walker, CSV parsing, typed record shape, and failure
modes against the on-disk fixtures under tests/fixtures/sim_engine/.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from src import sim_ingest
from src.exceptions import ReconciliationError, SchemaValidationError
from src.schemas import StoreSummaryRecord

# ==========================================================
# load_store_summaries: happy path
# ==========================================================


def test_load_store_summaries_returns_iterable_of_records(sim_happy_root):
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    assert records
    assert all(isinstance(r, StoreSummaryRecord) for r in records)


def test_load_store_summaries_total_row_count(sim_happy_root):
    """3 dates x 8 stores = 24 records across every store_summary.csv."""
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    assert len(records) == 24


def test_load_store_summaries_field_types(sim_happy_root):
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    first = records[0]
    assert isinstance(first.date, date)
    assert isinstance(first.store_id, int)
    assert isinstance(first.net_sales_total, float)
    assert isinstance(first.transactions_total, int)
    assert isinstance(first.labor_cost_pct, float)
    assert isinstance(first.source_path, str)


def test_load_store_summaries_labor_cost_pct_canonical_values(sim_happy_root):
    """Each profile's labor_cost_pct must match the canonical seed values:
    suburban-family 0.105, urban-dense 0.115, value-market 0.120."""
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    by_store = {r.store_id: r.labor_cost_pct for r in records if r.date == date(2024, 6, 15)}
    for sid in (1, 2, 3):
        assert by_store[sid] == pytest.approx(0.105)
    for sid in (4, 5, 6):
        assert by_store[sid] == pytest.approx(0.115)
    for sid in (7, 8):
        assert by_store[sid] == pytest.approx(0.120)


def test_load_store_summaries_source_path_points_at_csv(sim_happy_root):
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    paths = {Path(r.source_path) for r in records}
    assert len(paths) == 3  # three distinct store_summary.csv files
    for p in paths:
        assert p.name == "store_summary.csv"
        assert p.exists()


def test_load_store_summaries_covers_all_three_dates(sim_happy_root):
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    dates = {r.date for r in records}
    assert dates == {date(2024, 6, 15), date(2024, 6, 16), date(2024, 6, 17)}


def test_load_store_summaries_covers_all_eight_stores(sim_happy_root):
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    store_ids = {r.store_id for r in records}
    assert store_ids == set(range(1, 9))


def test_load_store_summaries_values_nonzero(sim_happy_root):
    """Spot-check a known row: store 1 on 2024-06-15 has net_sales_total 87400.00."""
    records = list(sim_ingest.load_store_summaries(sim_happy_root))
    match = [
        r for r in records
        if r.date == date(2024, 6, 15) and r.store_id == 1
    ]
    assert len(match) == 1
    assert match[0].net_sales_total == pytest.approx(87400.00)
    assert match[0].transactions_total == 2300


# ==========================================================
# load_store_summaries: failure modes
# ==========================================================


def test_load_store_summaries_missing_column_raises(sim_corrupt_root):
    """Missing net_sales_total must raise SchemaValidationError citing the file."""
    with pytest.raises(SchemaValidationError) as excinfo:
        list(sim_ingest.load_store_summaries(sim_corrupt_root))
    msg = str(excinfo.value)
    assert "net_sales_total" in msg
    assert "store_summary.csv" in msg


def test_load_store_summaries_missing_file_raises(sim_partial_root):
    """A walked date directory without store_summary.csv must raise ReconciliationError."""
    with pytest.raises(ReconciliationError) as excinfo:
        list(sim_ingest.load_store_summaries(sim_partial_root))
    msg = str(excinfo.value)
    assert "06" in msg and "17" in msg and "2024" in msg


def test_load_store_summaries_empty_tree_raises(tmp_path):
    """No date directories at all is a reconciliation failure (not zero rows)."""
    (tmp_path / "daily").mkdir()
    with pytest.raises(ReconciliationError):
        list(sim_ingest.load_store_summaries(tmp_path))


def test_load_store_summaries_nonexistent_root_raises(tmp_path):
    """Missing daily/ subtree entirely is also a reconciliation failure."""
    with pytest.raises(ReconciliationError):
        list(sim_ingest.load_store_summaries(tmp_path / "does_not_exist"))


# ==========================================================
# load_dim_stores
# ==========================================================


def test_load_dim_stores_returns_dataframe(sim_happy_root):
    df = sim_ingest.load_dim_stores(sim_happy_root)
    assert isinstance(df, pd.DataFrame)


def test_load_dim_stores_has_store_id_int(sim_happy_root):
    df = sim_ingest.load_dim_stores(sim_happy_root)
    assert "store_id" in df.columns
    assert pd.api.types.is_integer_dtype(df["store_id"])


def test_load_dim_stores_row_count(sim_happy_root):
    df = sim_ingest.load_dim_stores(sim_happy_root)
    assert len(df) == 8
    assert set(df["store_id"]) == set(range(1, 9))


def test_load_dim_stores_missing_required_column_raises(tmp_path):
    """A dim_stores.csv missing store_id must raise SchemaValidationError."""
    dims = tmp_path / "dimensions"
    dims.mkdir()
    (dims / "dim_stores.csv").write_text(
        "store_name,city\n"
        "Knot Shore Downtown,Saint Louis\n",
        encoding="utf-8",
    )
    with pytest.raises(SchemaValidationError) as excinfo:
        sim_ingest.load_dim_stores(tmp_path)
    assert "store_id" in str(excinfo.value)


# ==========================================================
# load_promotions
# ==========================================================


def _write_promotions(tmp_path, text):
    path = tmp_path / "promotions.csv"
    path.write_text(text, encoding="utf-8")
    return path


def test_load_promotions_parses_dates_and_department(tmp_path):
    path = _write_promotions(
        tmp_path,
        "promo_id,department_id,promo_name,promo_type,discount_pct,start_date,"
        "end_date,lift_factor\n"
        "1,9,Winter Event,bundle,0.15,2024-01-17,2024-01-23,1.1\n",
    )
    df = sim_ingest.load_promotions(path)
    assert df.to_dict("records") == [{
        "department_id": 9,
        "start_date": pd.Timestamp("2024-01-17").date(),
        "end_date": pd.Timestamp("2024-01-23").date(),
    }]


def test_load_promotions_missing_file_raises(tmp_path):
    with pytest.raises(SchemaValidationError, match="promotions.csv not found"):
        sim_ingest.load_promotions(tmp_path / "promotions.csv")


def test_load_promotions_missing_column_raises(tmp_path):
    path = _write_promotions(tmp_path, "department_id,start_date\n1,2024-01-01\n")
    with pytest.raises(SchemaValidationError) as excinfo:
        sim_ingest.load_promotions(path)
    assert excinfo.value.context["missing_columns"] == ["end_date"]


def test_load_promotions_end_before_start_raises(tmp_path):
    path = _write_promotions(
        tmp_path, "department_id,start_date,end_date\n3,2024-02-10,2024-02-01\n",
    )
    with pytest.raises(SchemaValidationError, match="ends before it starts"):
        sim_ingest.load_promotions(path)


# ==========================================================
# Rows whose field count differs from the header
# ==========================================================

_S_HEADER = "date_key,store_id,net_sales_total,transactions_total,labor_cost_pct\n"
_D_HEADER = (
    "date_key,store_id,department_id,net_sales,transactions,units_sold,"
    "gross_margin_pct\n"
)


def _tree_with(tmp_path, summary_rows, department_rows=None):
    day = tmp_path / "out" / "daily" / "2024" / "06" / "15"
    day.mkdir(parents=True)
    (day / "store_summary.csv").write_text(_S_HEADER + summary_rows, encoding="utf-8")
    (day / "department_sales.csv").write_text(
        _D_HEADER + (department_rows or ""), encoding="utf-8",
    )
    return tmp_path / "out"


@pytest.mark.parametrize("bad_row, reason", [
    ("2024-06-15,1,87400.00,2300\n", "last field missing"),
    ("2024-06-15,1,87400.00\n", "cut early"),
    ("2024-06-15,1,87400.00,2300,0.105,extra\n", "extra field"),
])
def test_store_summary_row_with_wrong_field_count_is_rejected(tmp_path, bad_row, reason):
    root = _tree_with(tmp_path, "2024-06-15,2,1000.00,10,0.10\n" + bad_row)
    with pytest.raises(SchemaValidationError) as excinfo:
        list(sim_ingest.load_store_summaries(root))
    assert excinfo.value.context["line"] == 3
    assert excinfo.value.context["path"].endswith("store_summary.csv")
    assert "field count" in str(excinfo.value)


@pytest.mark.parametrize("bad_row", [
    "2024-06-15,1,1,1000.00,50,1\n",                 # units cut, margin lost
    "2024-06-15,1,1,1000.00\n",                       # cut early
    "2024-06-15,1,1,1000.00,50,120,0.30,0.30\n",      # extra field
])
def test_department_row_with_wrong_field_count_is_rejected(tmp_path, bad_row):
    root = _tree_with(tmp_path, "2024-06-15,1,1000.00,10,0.10\n", bad_row)
    with pytest.raises(SchemaValidationError) as excinfo:
        list(sim_ingest.load_department_sales(root))
    assert excinfo.value.context["line"] == 2
    assert "field count" in str(excinfo.value)
