"""Write a sim-shaped output tree from the committed canonical files.

CI has no sim checkout, so the database tests rebuild the sim's daily
CSVs for any date range from the canonical parquet files: the columns the
ETL reads, with every float written by ``repr`` so it parses back to the
same bits. The promotion schedule is the seed-42 one captured with the
contract fixture. Loading this tree must reproduce the canonical files;
the same check against a real sim tree is run by hand (docs/database.md).
"""

from __future__ import annotations

import math
import shutil
from datetime import date
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
CANONICAL = REPO_ROOT / "data" / "processed" / "canonical"
PROMOTIONS = (
    REPO_ROOT / "tests" / "fixtures" / "sim_engine_contract" / "output"
    / "promotions" / "promotions.csv"
)

STORE = pd.read_parquet(CANONICAL / "store_daily_metrics.parquet")
DEPARTMENT = pd.read_parquet(CANONICAL / "department_daily_metrics.parquet")
DIM_STORES = pd.read_parquet(CANONICAL / "dim_stores.parquet")
FLAGS = pd.read_parquet(CANONICAL / "anomaly_flags.parquet")


def _cell(value: object) -> str:
    if isinstance(value, float):
        return "" if math.isnan(value) else repr(value)
    return str(value)


def write_day(root: Path, d: date) -> None:
    folder = root / "daily" / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}"
    folder.mkdir(parents=True, exist_ok=True)
    store = STORE[STORE["date"] == d]
    lines = ["date_key,store_id,net_sales_total,transactions_total,labor_cost_pct"]
    for r in store.itertuples(index=False):
        lines.append(",".join(_cell(v) for v in (
            d.isoformat(), int(r.store_id), float(r.total_sales),
            int(r.transaction_count), float(r.labor_cost_pct),
        )))
    (folder / "store_summary.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    dept = DEPARTMENT[DEPARTMENT["date"] == d]
    lines = ["date_key,store_id,department_id,net_sales,transactions,units_sold,gross_margin_pct"]
    for r in dept.itertuples(index=False):
        lines.append(",".join(_cell(v) for v in (
            d.isoformat(), int(r.store_id), int(r.department_id), float(r.net_sales),
            int(r.transactions), int(r.units_sold), float(r.gross_margin_pct),
        )))
    (folder / "department_sales.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_tree(root: Path, dates: list[date]) -> Path:
    """Dimension, promotions and one folder per date under ``root``."""
    (root / "dimensions").mkdir(parents=True, exist_ok=True)
    DIM_STORES.to_csv(root / "dimensions" / "dim_stores.csv", index=False)
    (root / "promotions").mkdir(parents=True, exist_ok=True)
    shutil.copyfile(PROMOTIONS, root / "promotions" / "promotions.csv")
    for d in dates:
        write_day(root, d)
    return root


def canonical_slice(frame: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    rows = frame[(frame["date"] >= start) & (frame["date"] <= end)]
    return rows.reset_index(drop=True)
