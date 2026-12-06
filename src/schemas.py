"""Column contracts and typed records for the sim engine ingestion flow.

This module defines the boundary between the source adapter
(``sim_ingest``) and the transform (``sim_transform``). Constants here are
the source-of-truth for every schema assertion: the adapter validates
inputs against ``*_REQUIRED_COLUMNS``, the transform emits exactly the
columns in ``STORE_DAILY_METRICS_COLUMNS``, and both sides agree on the
shape of :class:`StoreSummaryRecord`.
"""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
from typing import NamedTuple

STORE_SUMMARY_REQUIRED_COLUMNS: frozenset[str] = frozenset(
    {
        "date_key",
        "store_id",
        "net_sales_total",
        "transactions_total",
        "labor_cost_pct",
    }
)
"""Columns the adapter must find in every ``store_summary.csv``.

Extra columns (``gross_sales_total``, ``labor_cost``, ...) are silently
ignored so additions to the sim engine's output do not break ingestion.
"""

DIM_STORES_REQUIRED_COLUMNS: frozenset[str] = frozenset({"store_id"})
"""Columns the adapter must find in ``dim_stores.csv``.

Only ``store_id`` is validated; downstream transform uses it purely for
referential validation against records yielded from store summaries.
"""

STORE_DAILY_METRICS_COLUMNS: tuple[str, ...] = (
    "date",
    "store_id",
    "total_sales",
    "transaction_count",
    "avg_basket_size",
    "labor_cost_pct",
)
"""Ordered target schema written to ``store_daily_metrics.parquet``."""


class StoreSummaryRecord(NamedTuple):
    """One row of a sim engine ``store_summary.csv`` after parsing.

    Attributes
    ----------
    date:
        The observation date (``date_key`` parsed from ``YYYY-MM-DD``).
    store_id:
        Integer store identifier, from the chain's ``dim_stores.csv``.
    net_sales_total:
        Net sales after returns and discounts. Mapped to ``total_sales``
        in the target schema.
    transactions_total:
        Count of transactions for the store-day; denominator for
        ``avg_basket_size``.
    labor_cost_pct:
        Labor cost as a fraction of net sales for the store-day. Carried
        through to the target schema as ``labor_cost_pct``; ``NaN`` when
        the source cell is empty.
    source_path:
        Absolute or repo-relative path to the source CSV, carried through
        so errors raised downstream can identify the offending file.
    """

    date: date
    store_id: int
    net_sales_total: float
    transactions_total: int
    labor_cost_pct: float
    source_path: str


DEPARTMENT_SALES_REQUIRED_COLUMNS: frozenset[str] = frozenset(
    {
        "date_key",
        "store_id",
        "department_id",
        "net_sales",
        "transactions",
        "units_sold",
        "gross_margin_pct",
    }
)
"""Columns the adapter must find in every ``department_sales.csv``.

Extra columns (``gross_sales``, ``cogs``, ``discount_amount``,
``discount_rate``, ``promo_flag``, ``avg_ticket``, ``gross_margin``)
are silently ignored so additions to the sim engine's output do not
break ingestion.
"""

DEPARTMENT_DAILY_METRICS_COLUMNS: tuple[str, ...] = (
    "date",
    "store_id",
    "department_id",
    "net_sales",
    "transactions",
    "units_sold",
    "gross_margin_pct",
)
"""Ordered target schema written to ``department_daily_metrics.parquet``."""

DIM_STORES_FULL_COLUMNS: tuple[str, ...] = (
    "store_id",
    "store_name",
    "street",
    "subdivision",
    "city",
    "zip",
    "county_fips",
    "trade_area_profile",
    "sqft",
    "open_date",
    "base_daily_revenue",
    "close_date",
    "region",
)
"""Ordered output schema for ``dim_stores.parquet``, in the sim's order.

``street`` and ``subdivision`` say where a store is (a street name and a
subdivision or neighbourhood, never a house number). ``city``, ``zip``
and ``county_fips`` are empty for a chain without a places file.
``close_date`` is empty while a store trades; a store has rows on
``open_date <= date < close_date``. ``region`` is the chain's grouping of
its stores, or empty.

Distinct from :data:`DIM_STORES_REQUIRED_COLUMNS`, which is the
validation contract for the source adapter (only ``store_id`` is
required to be present and coerced). This constant defines the full
column ordering of the canonical artifact written by ``sim_cli``.
"""


class DepartmentSalesRecord(NamedTuple):
    """One row of a sim engine ``department_sales.csv`` after parsing.

    Attributes
    ----------
    date:
        The observation date (``date_key`` parsed from ``YYYY-MM-DD``).
    store_id:
        Integer store identifier, from the chain's ``dim_stores.csv``.
    department_id:
        Integer department identifier (see the sim's
        ``dim_departments.csv`` for names).
    net_sales:
        Net sales for the store-day-department triple.
    transactions:
        Transaction count involving items from this department on the
        store-day.
    units_sold:
        Total units sold across the department on the store-day.
    gross_margin_pct:
        Gross margin as a fraction (``0.32`` represents 32%); preserved
        as emitted by the sim engine.
    source_path:
        Absolute or repo-relative path to the source CSV, carried through
        so errors raised downstream can identify the offending file.
    """

    date: date
    store_id: int
    department_id: int
    net_sales: float
    transactions: int
    units_sold: int
    gross_margin_pct: float
    source_path: str


ANOMALY_FLAG_COLUMNS: tuple[str, ...] = (
    "date",
    "store_id",
    "rule_id",
    "actual_value",
    "expected_low",
    "expected_high",
    "distance_from_band",
    "severity_score",
    "severity_level",
)
"""Ordered target schema written to ``anomaly_flags.parquet``."""

SEVERITY_LEVELS: tuple[str, ...] = ("info", "warning", "critical")
"""Allowed values for the ``severity_level`` column, ordered low-to-high."""

RULE_IDS: tuple[str, ...] = (
    "revenue_band",
    "labor_pct_band",
    "avg_ticket_band",
    "transactions_band",
    "yoy_comp",
    "revenue_zscore_28d",
    "department_coverage",
    "gross_margin_band",
    "department_reconciliation",
)
"""Allowed values for the ``rule_id`` column, in canonical order.

The first five are statistical-band rules evaluated at store-day grain.
``revenue_zscore_28d`` is a rolling-baseline rule evaluated at
store-day grain; its expected value is learned from the prior 28
observations for the store rather than configured.

The last three read the department-grain metrics frame, grouping it on
``(date, store_id)`` to emit store-day flags. ``department_coverage``
checks the shape of the data (department row count, duplicate department
ids). ``gross_margin_band`` checks each department's ``gross_margin_pct``
against an expected band. ``department_reconciliation`` checks that the
department ``net_sales`` sum matches the store-grain ``total_sales``;
it is the only rule that reads both grains.
"""

PROFILES_PATH = Path(__file__).resolve().parent.parent / "config" / "profiles" / (
    "trade_area_profiles.csv"
)
"""The one list of trade area profiles. The warehouse reads the same file
as a dbt seed (``warehouse/dbt_project.yml`` seed-paths), so a store's
profile is checked against the same names in Python and in SQL."""


def load_known_profiles(path: Path = PROFILES_PATH) -> frozenset[str]:
    """The ``trade_area_profile`` column of the profiles file."""
    with Path(path).open(encoding="utf-8", newline="") as f:
        return frozenset(row["trade_area_profile"] for row in csv.DictReader(f))


KNOWN_PROFILES: frozenset[str] = load_known_profiles()
"""Trade area profiles a store may have. A profile also needs bands in
the detection rules config before a store with it can be checked."""
