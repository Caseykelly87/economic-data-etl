# Warehouse: SQL models over the landing tables

This folder is a dbt project that runs on Postgres. dbt builds SQL models
in dependency order and runs tests on them. Its sources are the
`grocery.*` landing tables that the ETL's database load writes (see
[docs/database.md](../docs/database.md)). It builds staging views, three
daily marts that grow by date, three serving marts the API reads (one per
`/summary` resource) and four analysis marts, with the business rules
written down as tests.

## What it is and is not

- It is where every business aggregate the portal shows is defined: the
  serving marts hold the final, rounded figures, and the API is designed
  to read each one with a single select (query shapes below). The API
  keeps its own landing-table SQL as a fallback for a database where the
  marts do not exist yet.
- It holds no data of its own: every table can be rebuilt from the
  landing tables with `dbt build --full-refresh`.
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
after the model it covers; `python run_dbt.py build --full-refresh`
rebuilds the incremental marts from scratch; `python run_dbt.py clean`
removes `target/` and `logs/`.

## Read access

dbt drops and recreates the table marts on every build, which also drops
any grant made on them by hand. Set `KS_READ_ROLE` to the role that reads
the marts (for example the API's read-only role) and every build grants
it `select` on each mart, `usage` on the `marts` schema, and default
`select` on tables the build user creates in `marts` later, so a new mart
is readable from its first build:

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
| `grocery_staging` | staging views and the `detection_rule_groups` and `trade_area_profiles` seeds |
| `marts` | mart tables, and `mart_builds` (one row per serving mart's last build) |

The `trade_area_profiles` seed is `config/profiles/trade_area_profiles.csv`
(a second seed path in `dbt_project.yml`). The dashboard orders trade
areas by its `display_order`; a profile it does not list sorts after the
listed ones, by name. It is not a list of allowed profiles: a chain
defines its own, and staging only requires that every store has one.

## Lineage

```
grocery.store_daily_metrics       -> stg_store_daily_metrics       \
grocery.department_daily_metrics  -> stg_department_daily_metrics   > store_day, department_day,
grocery.anomaly_flags             -> stg_anomaly_flags             /  exception_list (incremental)
grocery.dim_stores                -> stg_dim_stores -> dim_store
                                                    |
store_day, department_day, exception_list, dim_store
    -> dashboard_summary, store_summary, department_summary   (serving)
    -> fct_department_margin_by_fiscal_period, fct_anomaly_summary
stg_store_daily_metrics -> dim_fiscal_date
```

`dbt ls --resource-type exposure` lists the six API endpoints
(`models/exposures.yml`) and the marts each one reads; `dbt docs
generate` draws the whole graph. No mart reads a source directly.

### Staging (views)

Renames and types; drops the landing tables' `line_no` and keeps
`load_id`, the run that wrote the row, which the incremental marts use.

- Money becomes `numeric(14, 2)` and the labor and margin rates
  `numeric(9, 4)`, so every sum in the marts is an exact decimal. The
  casts are lossless only while landed values have at most two and four
  decimals; `assert_staging_casts_are_lossless` compares every landed row
  with its staged row and fails the build if a cast changed a value.
- `stg_department_daily_metrics` keeps one copy of each exact duplicate
  department row (the sim injects them on purpose; 29 in the frozen
  window) and counts the copies in `source_row_count`.

### Daily marts (incremental)

| Mart | Grain | Holds |
|---|---|---|
| `store_day` | store, date | landed store figures, trailing 28-day average sales, flag counts by severity |
| `department_day` | store, date, department | de-duplicated department rows with margin dollars (`net_sales * gross_margin_pct`, exact) |
| `exception_list` | store, date, rule | every flag as landed |

### Serving marts (one per API resource)

Each holds the final figures for its endpoints in rows told apart by a
section column, so an endpoint is one filtered select with no arithmetic.
Rebuilt in full on every run from the daily marts.

| Mart | Sections | Read by |
|---|---|---|
| `dashboard_summary` | `window`, `period` (recent, pop, yoy), `day`, `store`, `trade_area` | `GET /summary/dashboard` |
| `store_summary` | `store`, `day` (current year with the year before), `department`, `flag`; stores that have opened by the last date only | `GET /summary/stores`, `GET /summary/stores/{store_id}` |
| `department_summary` (`period_grain`) | `window`, `period`, `store`, `day` | `GET /summary/departments`, `GET /summary/departments/{department_id}` |
| `exception_list` with `dim_store` | | `GET /summary/exceptions` |

Stores that open and close: a store trades on `open_date <= date <
close_date`. Trade area rows count the profile's stores open on the
window's last day (`store_count`) and give sales per store as each day's
sales shared among the stores open that day, summed
(`avg_sales_per_store`); `department_summary.total_stores` counts the
stores that traded in the window; the window and period rows of
`dashboard_summary` count store-days (`store_days`), the denominator of a
flag rate. With the same stores open every day these equal plain counts
and averages.

Arithmetic: sums are exact decimals; every average and ratio is rounded
once, money to 2 decimals and ratios to 6, half away from zero
(`macros/rounding.sql`), and stored as double precision like the landing
tables. Margins are weighted by sales (margin dollars over net sales).
Department figures are after de-duplication. The recent, prior and
year-earlier periods follow the rule in `macros/comparison_periods.sql`.
The period rows are chain totals over every store that traded in each
period, so a store opened since the earlier period counts as growth in
the period-over-period and year-over-year comparison; they are not
same-store figures. `store_days` on each period row shows how much of the
change is store count. The detection rule `yoy_comp` is different: it
compares each store with itself 364 days earlier, so an opening never
looks like growth there.

The query each endpoint runs:

```sql
-- /summary/dashboard
select * from marts.dashboard_summary
order by section, sort_order nulls last, period nulls last, date nulls last;

-- /summary/stores
select * from marts.store_summary where section = 'store' order by store_id;

-- /summary/stores/{store_id}
select * from marts.store_summary where store_id = :store_id
order by case section when 'store' then 0 when 'day' then 1 when 'department' then 2 else 3 end,
    date nulls last, department_id nulls last, rule_id nulls last;

-- /summary/departments
select * from marts.department_summary where period_grain = 'window' order by department_id;

-- /summary/departments/{department_id}
select * from marts.department_summary where department_id = :department_id
order by case period_grain when 'window' then 0 when 'period' then 1 when 'store' then 2 else 3 end,
    period nulls last, sort_order nulls last, date nulls last;
```

`/summary/exceptions` filters `exception_list` by date range and pages
it newest first, with the totals and facets over the whole range, in one
statement (a CTE for the matching rows, an aggregate over it and a
lateral page).

### Analysis marts (tables)

- `dim_store` (every store of the chain, also stores not open yet, with
  `open_date` and `close_date`), and `dim_fiscal_date` with the sim's
  4-4-5 fiscal calendar over the loaded window
- `fct_department_margin_by_fiscal_period`: chain-wide net sales and
  sales-weighted gross margin per fiscal period and department
- `fct_anomaly_summary`: flags per rule, store and month, split by
  severity

Every mart has an enforced contract (`config.contract.enforced` with a
type for every column in `models/marts/_*.yml`), so a changed column
type or name fails the build before a reader sees it.

## Why the daily marts are incremental

The landing tables grow by one business date a day, and a date can be
loaded again later. A daily mart rebuilds only the dates written by a run
newer than the newest `load_id` it holds (`macros/incremental_dates.sql`):

1. A pre-hook works out those dates once, from all three staging models,
   into a temporary table, and deletes their rows. Working the set out
   once matters: deleting first lowers the watermark, so a second
   calculation would also select dates that were never deleted.
2. The model inserts the rows for those dates (`macros/fact_rows.sql`).
   `store_day` also rebuilds the 27 days after each changed date, whose
   trailing window includes it.

dbt's built-in delete+insert deletes only the keys present in the new
rows, so a date loaded again with no flags would keep its old ones;
deleting by date first does not have that gap. A date removed from the
landing tables altogether is not detected; `--full-refresh` handles that.

The serving marts are not incremental, by decision. Most of their rows
are one per section, store or department, and the rows that do grow
with the data (one per day in each) are a few thousand. Each rebuilds
from the daily marts in well under a second (0.05 to 0.49 s on two years
of data), and many of their figures depend on the whole window (totals,
comparison periods, the current year, rankings), so an incremental
version would have to work out which rows a new date touches. A full
rebuild cannot drift from the daily marts; an incremental one could.

## How a reader knows a mart is current

Each serving mart's build writes one row to `marts.mart_builds`
(`mart_name`, `source_load_id`, `built_at`): the landing load the mart
reflects and when it was built. A daily mart's landing load is
`max(load_id)` of the store landing rows when it read them; a serving
mart takes the lowest of its inputs'. Every load, a new business date or
an old date loaded again, writes store rows under a new, higher run id,
so a mart is current exactly when

```sql
select builds.source_load_id is not distinct from landing.load_id as current,
       builds.built_at
from (select max(load_id) as load_id from grocery.store_daily_metrics) as landing
left join marts.mart_builds as builds on builds.mart_name = 'dashboard_summary';
```

returns true (the same for `store_summary`, `department_summary` and
`exception_list`). A mart with no row has never been built by this
version and is not current. This catches the case a date check misses: a
build that rebuilds `store_day` and then stops, for example on a failing
test, leaves the serving marts downstream of it with old figures and an
old row. `tests/test_warehouse_build_postgres.py` reproduces that build.

The record is one row per mart, so writing it costs the same however
large the mart is. `exception_list` is incremental: a build deletes and
inserts only the dates it rebuilds, and its row in `mart_builds` is also
its watermark, so a load that brought no flags still moves it. The three
table marts also keep `source_load_id` on their rows (they are rebuilt
in full anyway); it always equals their `mart_builds` row.

## Why the serving marts hold finished figures

The summary endpoints take no window parameter: each window is the data
itself and the periods follow from it, so the figures change only when
the pipeline runs. Computing them once per build puts every aggregate in
one place, tested in SQL, and leaves the API one select per request with
no arithmetic. The alternative, daily-grain marts with one grouped
statement in the API per request, would have kept the period rule, the
rounding and the rankings in the API's SQL. The one parameterised
endpoint, `/summary/exceptions` (date range and paging), reads the
daily-grain `exception_list`.

## Tests

Generic tests (`unique`, `not_null`, `relationships`,
`accepted_values`, and in `tests/generic/` `unique_combination` for
multi-column keys and `at_least` for open-ended keys such as department
ids) are declared next to each model in the `_*.yml` files, along with
contract constraints. The pytest tests in the repository's
`tests/test_warehouse_build_postgres.py` (run when `KS_DBT_PYTHON` names
this environment's python and `TEST_DATABASE_URL` a throwaway database)
run real builds and check `marts.mart_builds`, that an incremental build
leaves unchanged dates' rows untouched, that a `redetect` run's dates are
rebuilt by the next build and every serving mart then reads as current,
and the figures when stores open part-way through. Twelve singular tests in
`tests/` here state business rules; each returns the rows that break the
rule:

| Test | Rule |
|---|---|
| `assert_staging_casts_are_lossless` | Staging's decimal casts change no landed value |
| `assert_daily_marts_match_landing_per_date` | Per date, the daily marts hold what was landed: rows, sales to the cent, transactions, units, duplicates and flag counts, against the landing tables' own float sums |
| `assert_summaries_match_landing` | The serving marts' sums equal the landing tables' to the cent: per date, over the window, per store and per department after a `SELECT DISTINCT` |
| `assert_incremental_marts_equal_a_full_rebuild` | Each incremental mart equals its own rows recomputed for every date from staging |
| `assert_comparison_periods_follow_the_rule` | The period macro gives the expected periods on nine worked windows |
| `assert_department_summary_rows_add_up_to_the_window` | Each department's day and store rows add up to its window row; window revenue shares add up to 1 |
| `assert_department_sales_reconcile_to_store_sales` | Department net sales add up to the store's net sales on every store-day, within $1, except store-days flagged `department_reconciliation` |
| `assert_store_days_follow_open_dates` | Every store has a row on each day of the loaded window it is open (`open_date <= date < close_date`) and none on any other day |
| `assert_store_sales_match_canonical_totals` | Net sales per year equal the published totals of the chain the database holds (the chain its latest successful load recorded in `ops.pipeline_runs`; `vars` in `dbt_project.yml`): reference-8 $225,516,853.87 in 2024 and $231,189,103.51 in 2025, knot-shore $618,967,711.72 and $698,278,530.44; later years and unlisted chains are not checked |
| `assert_margin_mart_keeps_all_department_sales` | The fiscal period roll-up neither drops nor double counts department sales |
| `assert_department_margin_gap_is_confined_to_reconciliation_breaks` | The gap between `store_day`'s and the margin mart's net sales equals the department-versus-store differences on the flagged store-days, and nothing else |
| `assert_trailing_28d_average_matches_its_window` | The trailing 28-day average equals a direct mean over the day and the 27 days before it, for every store on four probe days taken from the data; fails if the probes do not resolve |

The reconciliation exception covers all 111 store-days in the frozen
window flagged `department_reconciliation`, the injected integrity
breaches. The 29 store-days with a duplicated department row are not
flagged by that rule (it counts an exact duplicate once, as staging
does) and reconcile once staging removes the extra copy. This test
cannot catch a lost deduplication; the uniqueness test on
`stg_department_daily_metrics` does.

Over the frozen window the margin mart's net sales total
$456,705,055.34 and `store_day` totals $456,705,957.38. The $902.04
difference is the integrity breaches: on those store-days the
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
- A date deleted from the landing tables (rather than loaded again) stays
  in the incremental marts until a `--full-refresh`.
