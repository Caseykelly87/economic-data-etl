# Warehouse: SQL models over the canonical files

This folder is a dbt project that runs on DuckDB. dbt builds SQL models
in dependency order and runs tests on them; DuckDB is an in-process
analytical database that reads parquet files where they sit. Together
they turn the five canonical files in `data/processed/canonical/` into a
small set of tables that answer questions about sales, margin and
anomalies, with the business rules written down as tests.

## What it is not

- It is not what the API or the portal read. Both still read the
  canonical files. This layer is additive: removing it changes nothing
  else in the platform.
- It holds no data of its own. The sources are read in place, and the
  DuckDB database file is a build product in `target/`, which git
  ignores.
- It is not the macro warehouse. The FRED, BLS and ERS marts are built
  by `src/marts.py` in SQLite or Postgres.

## Running it

dbt needs its own virtual environment (see the header of
`requirements-warehouse.txt` for why):

```bash
python -m venv .venv-warehouse
source .venv-warehouse/bin/activate      # Windows: .venv-warehouse\Scripts\activate
pip install -r requirements-warehouse.txt
cd warehouse
dbt build --profiles-dir .
```

`dbt build` creates the views and tables and runs every test after the
model it covers. It writes `target/knot_shore.duckdb`. Two environment
variables change the defaults:

| Variable | Default | Meaning |
|---|---|---|
| `KS_CANONICAL_DIR` | `../data/processed/canonical` | Folder holding the five canonical files |
| `KS_DUCKDB_PATH` | `target/knot_shore.duckdb` | DuckDB database file to build into |

To look at the result, open the file with the DuckDB CLI or Python:

```python
import duckdb
con = duckdb.connect("target/knot_shore.duckdb", read_only=True)
con.sql("select * from fct_anomaly_summary order by flag_count desc limit 5").show()
```

`dbt clean` removes `target/` and `logs/`.

## Lineage

Sources (read in place):

- `canonical.store_daily_metrics` (parquet)
- `canonical.department_daily_metrics` (parquet)
- `canonical.dim_stores` (parquet)
- `canonical.anomaly_flags` (parquet)
- `canonical.detection_quality` (JSON)

Staging (views, one per source, renaming and typing):

- `stg_store_daily_metrics` from `store_daily_metrics`
- `stg_department_daily_metrics` from `department_daily_metrics`; also
  drops the sim's exact duplicate department rows (29 in the committed
  data)
- `stg_dim_stores` from `dim_stores`
- `stg_anomaly_flags` from `anomaly_flags`
- `stg_detection_quality` from `detection_quality`, flattened to one row
  per evaluation set (training, holdout) and rule

Marts (tables):

- `dim_store` from `stg_dim_stores`
- `dim_fiscal_date` from `stg_store_daily_metrics` (the date window),
  with the sim's 4-4-5 fiscal calendar
- `fct_store_daily_sales` from `stg_store_daily_metrics`: each
  store-day with its trailing 28-day average net sales
- `fct_department_margin_by_fiscal_period` from
  `stg_department_daily_metrics` and `dim_fiscal_date`: chain-wide net
  sales and sales-weighted gross margin per fiscal period and department
- `fct_anomaly_summary` from `stg_anomaly_flags` and
  `stg_detection_quality`: flags per rule, store and month, split by
  severity

## Tests

Generic tests (`unique`, `not_null`, `relationships`,
`accepted_values`, and `unique_combination` for multi-column keys in
`tests/generic/`) are declared next to each model in the `_*.yml`
files. Seven singular tests in `tests/` state business rules; each
returns the rows that break the rule:

| Test | Rule |
|---|---|
| `assert_department_sales_reconcile_to_store_sales` | Department net sales add up to the store's net sales on every store-day, within $1, except store-days flagged `department_reconciliation` |
| `assert_no_missing_store_days` | Every store has a row on every day of the window |
| `assert_store_sales_match_canonical_totals` | Net sales are $225,516,853.87 in 2024 and $231,189,103.51 in 2025 (`vars` in `dbt_project.yml`) |
| `assert_detection_quality_counts_match_flags` | The training figures in `detection_quality.json` match the committed flags, rule by rule |
| `assert_margin_mart_keeps_all_department_sales` | The fiscal period roll-up neither drops nor double counts department sales |
| `assert_department_margin_gap_is_confined_to_reconciliation_breaks` | The gap between the store mart's and the margin mart's net sales equals the department-versus-store differences on the flagged store-days, and nothing else |
| `assert_trailing_28d_average_matches_its_window` | The trailing 28-day average equals a direct mean over the day and the 27 days before it, for one store on four probe days |

The reconciliation exception covers all 140 store-days flagged
`department_reconciliation`: the 111 injected integrity breaches, which
are the only ones that fail the rule, and the 29 store-days with a
duplicated department row. The duplicates reconcile once staging removes
the extra copy, so the exception exempts them without needing to. This
test cannot catch a lost deduplication; the uniqueness test on
`stg_department_daily_metrics` does.

The margin mart does not tie to the store mart. Its net sales total
$456,705,055.34 and `fct_store_daily_sales` totals $456,705,957.38. The
$902.04 difference is the integrity breaches: on those store-days the
department rows deliberately do not add up to the store row. On every
other store-day the two agree to the cent.

`trailing_28d_avg_net_sales` averages the day and the 27 calendar days
before it. The detection rule's rolling baseline uses the 28 rows before
the day and leaves the day out, so the two "28-day" figures differ.

## Known gaps

- The canonical department file has no promotion flag, so the margin
  mart does not split promoted from regular sales. Detection reads
  promotions from the sim tree directly; carrying a flag into the
  canonical file would change its contents and every downstream hash.
- The window starts on 2024-01-01, the first day of fiscal 2024, but its
  last three days (2025-12-29 to 31) are fiscal 2026 period 1, so that
  period holds 3 days. `days_in_data` shows how much of each period is
  present.
