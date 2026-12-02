# Warehouse: SQL models over the landing tables

This folder is a dbt project that runs on Postgres. dbt builds SQL models
in dependency order and runs tests on them. Its sources are the
`grocery.*` landing tables that the ETL's database load writes (see
[docs/database.md](../docs/database.md)); it builds staging views and
mart tables from them, with the business rules written down as tests.

## What it is and is not

- The API is designed to read one of its marts, `marts.department_summary`,
  when it is current, and computes the same aggregate from the landing
  tables otherwise. Nothing reads `store_daily_sales` yet. Nothing else
  depends on the warehouse.
- It holds no data of its own: every table can be rebuilt from the
  landing tables with `dbt build`.
- It is not the macro warehouse. The FRED, BLS and ERS marts are built
  by `src/marts.py` into `staging` and `public_analytics`.

## Running it

dbt needs its own virtual environment (see the header of
`requirements-warehouse.txt` for why), and the database needs the
migrations and some loaded data:

```bash
python -m venv .venv-warehouse
source .venv-warehouse/bin/activate      # Windows: .venv-warehouse\Scripts\activate
pip install -r requirements-warehouse.txt
cd warehouse
DATABASE_URL=postgresql://user:password@host:5432/dbname python run_dbt.py build
```

dbt-postgres takes the host, port, user, password and database as
separate profile fields. `run_dbt.py` reads `DATABASE_URL` (the same
setting, and the same three spellings, as the rest of the project), puts
the parts in the `KS_PG_*` variables `profiles.yml` reads, and runs dbt
with any arguments you give it. `sslmode` is taken from the URL's query
string. `dbt build` creates the views and tables and runs every test
after the model it covers; `python run_dbt.py clean` removes `target/`
and `logs/`.

## Read access

dbt drops and recreates the mart tables on every build, which also drops
any grant made on them by hand. Set `KS_READ_ROLE` to the role that reads
the marts (for example the API's read-only role) and every build grants
it `select` on each mart table and `usage` on the `marts` schema:

```bash
cd warehouse && DATABASE_URL=postgresql://... KS_READ_ROLE=api_reader python run_dbt.py build
```

Unset, no grant is made. The name must be a lower-case identifier
(`run_dbt.py` refuses anything else, because it is used unquoted in the
`GRANT` statements). The role's access to the `grocery` landing tables
and `ops.pipeline_runs` is not dbt's business: those tables are created
once by the migrations, so a one-time grant at deploy time holds.

## Schemas

A macro (`macros/generate_schema_name.sql`) makes dbt use each folder's
schema name as it is:

| Schema | Holds |
|---|---|
| `grocery_staging` | staging views and the `detection_rule_groups` seed |
| `marts` | mart tables |

## Lineage

Sources (`grocery` schema, written by `python -m src.grocery_cli`):
`store_daily_metrics`, `department_daily_metrics`, `dim_stores`,
`anomaly_flags`.

Staging (views, renaming and typing; load bookkeeping dropped):

- `stg_store_daily_metrics`, `stg_dim_stores`, `stg_anomaly_flags`
- `stg_department_daily_metrics`: also keeps one copy of each exact
  duplicate department row (the sim injects them on purpose; 29 in the
  frozen window) and counts the copies in `source_row_count`

Seed: `detection_rule_groups`, which rules are scored against injected
anomalies (must match `scripts/evaluate_detection.py`; a pytest checks
it).

Marts (tables):

- `department_summary`: per department over the whole loaded window and
  per calendar month: net sales, transactions, units, stores, days,
  sales-weighted gross margin, revenue share and the duplicate rows
  dropped. Read by the API.
- `store_daily_sales`: each store-day as landed with the store's name,
  trade area and flag counts by severity. Read by the API.
- `dim_store`, and `dim_fiscal_date` with the sim's 4-4-5 fiscal calendar
  over the loaded window
- `fct_store_daily_sales`: each store-day with its trailing 28-day
  average net sales
- `fct_department_margin_by_fiscal_period`: chain-wide net sales and
  sales-weighted gross margin per fiscal period and department
- `fct_anomaly_summary`: flags per rule, store and month, split by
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
| `assert_no_missing_store_days` | Every store has a row on every day of the loaded window |
| `assert_store_sales_match_canonical_totals` | Net sales are $225,516,853.87 in 2024 and $231,189,103.51 in 2025 (`vars` in `dbt_project.yml`); later years are not checked |
| `assert_margin_mart_keeps_all_department_sales` | The fiscal period roll-up neither drops nor double counts department sales |
| `assert_department_margin_gap_is_confined_to_reconciliation_breaks` | The gap between the store mart's and the margin mart's net sales equals the department-versus-store differences on the flagged store-days, and nothing else |
| `assert_trailing_28d_average_matches_its_window` | The trailing 28-day average equals a direct mean over the day and the 27 days before it, for every store on four probe days taken from the data; fails if the probes do not resolve |
| `assert_department_summary_months_add_up_to_the_window` | Each department's month rows add up to its window row, and window revenue shares add up to 1 |

The reconciliation exception covers all 140 store-days in the frozen
window flagged `department_reconciliation`: the 111 injected integrity
breaches, which are the only ones that fail the rule, and the 29
store-days with a duplicated department row. The duplicates reconcile
once staging removes the extra copy. This test cannot catch a lost
deduplication; the uniqueness test on `stg_department_daily_metrics`
does.

Over the frozen window the margin mart's net sales total
$456,705,055.34 and `fct_store_daily_sales` totals $456,705,957.38. The
$902.04 difference is the integrity breaches: on those store-days the
department rows deliberately do not add up to the store row.

## Why Postgres only

The same models could run on DuckDB straight over the canonical parquet
files, without a database. A second target is worth keeping only if the
models stay portable, with dialect differences confined to the sources.
They would not: the date spine, ISO week functions, integer division,
rounding of doubles and the JSON handling of `detection_quality.json`
all differ between the two, and the JSON file is not a database table.
So there is one target. The check that the evaluation counts match the
flags is a pytest (`tests/test_detection_quality_counts.py`).

## Known gaps

- The landed department rows carry no promotion flag, so the margin
  mart does not split promoted from regular sales. Detection reads the
  promotion schedule (`grocery.promotions`) separately.
- The frozen window starts on 2024-01-01, the first day of fiscal 2024,
  but its last three days (2025-12-29 to 31) are fiscal 2026 period 1.
  `days_in_data` shows how much of each period is present.
