# Architecture reference

The README is the short version. This page holds the details: module
map, data flow, the contracts with the sim engine and the API, the
macro warehouse tables and the error and logging conventions.

## Module map

| Path | Responsibility |
|---|---|
| `src/sim_ingest.py` | Source adapter for the sim tree: directory walk, CSV parsing into typed records, required-column checks, store open and close dates, the chain named in `manifest.json`. The only module that knows the CSV format. |
| `src/sim_validate.py` | Data quality rules on the parsed records (row counts against the raw files, dates against folders, unique store-days, store rows exactly on each store's open dates, non-negative sales and counts). |
| `src/sim_transform.py` | Records to output frames: orphan `store_id` check, `avg_basket_size`, labor blanked on closed days, deterministic sort. No file access. |
| `src/sim_cli.py` | Grocery ingest CLI: load, validate, transform, then write the three parquets. |
| `src/detect_rules.py` | Config loader and validator, the rules config for a chain (`rules_path_for_chain`), the nine rule functions, severity helpers. Pure pandas and numpy; the band rules share one array helper, `_band_flags`, and the z-score takes each window's statistics from the window alone (`trailing_window_stats`). |
| `src/detect_cli.py` | Detection CLI: reads the parquets and the rules YAML, writes `anomaly_flags.parquet`. |
| `src/atomic_io.py` | Temp-file-then-`os.replace` writers: parquet for both CLIs, text for the series metadata files. |
| `src/schemas.py` | Column contracts, typed records, `RULE_IDS` and `SEVERITY_LEVELS`. |
| `src/exceptions.py` | `SimIngestError` and `DetectionError` families, and `DatabaseLoadError`. |
| `src/db.py` | Reads `DATABASE_URL` and moves every accepted Postgres spelling onto the psycopg2 driver. |
| `src/grocery_load.py` | Database sink: reads a date range from the sim tree, refuses a chain other than the database's, detects it with the loaded rows of the 364 days before as history, and replaces those dates in the `grocery` landing tables in one transaction (delete, then `COPY`). |
| `src/grocery_cli.py` | Database CLI: `load-canonical`, `backfill`, `run-daily`, `pending-dates`, `redetect`; picks the chain's rules, records each run, what triggered it and its chain in `ops.pipeline_runs`. |
| `src/redetect.py` | Detects again the later dates whose look-back windows read a reloaded date, and any range `redetect` is given, rewriting only the dates whose flags change. |
| `src/migrate.py`, `migrations/` | Alembic migrations for every Postgres table, and a helper to run them from Python. |
| `scripts/build_canonical_fixtures.py` | Runs `sim_cli`, `detect_cli` and the evaluation into a staging folder, then publishes all files. |
| `scripts/evaluate_detection.py` | Scores the department rules against the sim's `anomaly_log.csv` and counts the value rules' flags as unlabelled outliers, for the training seed and, when given, a holdout seed scored with the same thresholds. |
| `scripts/derive_thresholds.py` | Derives every band in the rules YAML from the clean store-days, over the whole data or a date window (for a dated revision). With the evaluation scripts, the only code that reads the anomaly log. |
| `scripts/report_window_flags.py` | Clean-day flag counts per rule and month, and scored-rule recall, over a date window and a given rules config. |
| `src/extract.py` | FRED, BLS and ERS clients: retry with backoff, key redaction, change-detected raw snapshots. |
| `src/transform.py` | Raw payloads to the long format `series_id, series_name, date, value, source`. |
| `src/load.py` | Schemas and raw tables (SQLite `ATTACH` per schema, or Postgres schemas), upsert, the FRED watermark query. |
| `src/marts.py` | Full refresh of the staging table and the four marts in one transaction. |
| `src/main.py` | Macro pipeline entry point. |
| `src/config.py` | Paths, env vars, series catalogs, mart routing. |
| `src/observability.py` | structlog setup shared with stdlib logging. |
| `warehouse/` | dbt project on Postgres: staging views and marts over the `grocery` landing tables, with tests. See [warehouse/README.md](../warehouse/README.md). |

## Grocery data flow

1. `load_dim_stores` reads `dimensions/dim_stores.csv`.
2. `load_store_summaries` walks `daily/YYYY/MM/DD/` in sorted order and
   parses every `store_summary.csv`. A missing file, missing column or
   unparseable cell raises.
3. `validate_store_summaries` runs the store-grain rules.
4. `build_store_daily_metrics` renames `net_sales_total` to
   `total_sales` and `transactions_total` to `transaction_count`,
   computes `avg_basket_size` (NaN when there are no transactions),
   blanks `labor_cost_pct` when sales are zero and sorts by
   `(date, store_id)`.
5. The same walk, validation and transform run for
   `department_sales.csv`; duplicate department keys are logged.
6. Only now are the three parquets written, each through a temp file.
7. `detect_cli` validates the rules YAML (every rule present, every
   threshold key present), checks the parquet columns,
   checks every store's profile has a band, reads `promotions.csv` and
   marks each department row promoted or regular, joins
   `base_daily_revenue` and `trade_area_profile`, runs the rules and
   writes the flags sorted by `(date, store_id, rule_id)`.
8. `build_canonical_fixtures.py` concatenates every
   `daily/*/*/*/anomaly_log.csv`, runs the evaluation (training, the
   seed holdout and the time-based holdout) and, if every step passed
   and every floor holds on the training data and the seed holdout,
   moves the staged files into the output folder.

The database load runs steps 1 to 5 and 7 on a date range instead of
the whole tree (only those date folders are read), takes detection
history from the database, and writes to Postgres instead of parquet.
[database.md](database.md) describes it.

## Input contract (sim engine to ETL)

```
{root}/daily/{YYYY}/{MM}/{DD}/store_summary.csv
{root}/daily/{YYYY}/{MM}/{DD}/department_sales.csv
{root}/daily/{YYYY}/{MM}/{DD}/anomaly_log.csv      read only by the evaluation and threshold scripts
{root}/dimensions/dim_stores.csv
{root}/promotions/promotions.csv                   read by detect_cli for gross_margin_band
{root}/manifest.json                               chain_id, chain_definition_sha256 (database load)
```

| File | Columns the ETL requires | Extra columns |
|---|---|---|
| `store_summary.csv` | `date_key, store_id, net_sales_total, transactions_total, labor_cost_pct` | ignored |
| `department_sales.csv` | `date_key, store_id, department_id, net_sales, transactions, units_sold, gross_margin_pct` | ignored |
| `dim_stores.csv` | `store_id, store_name, street, subdivision, city, zip, county_fips, trade_area_profile, sqft, open_date, base_daily_revenue, close_date, region` | ignored |
| `manifest.json` | optional; `chain_id` (the sim's chain id rule) and `chain_definition_sha256` (64 hex), each optional | ignored |
| `anomaly_log.csv` | `date_key, store_id, anomaly_type` | `department_id, description` unused |
| `promotions.csv` | `department_id, start_date, end_date` (chain-wide, end inclusive) | ignored |

`trade_area_profile` may be any name, and every store needs one; the
rules file must have bands for it (detection names the store and
profile when it does not). Every store needs a valid
`open_date`; `close_date`, `city`, `zip`, `county_fips`, `street`,
`subdivision` and `region` may be blank, `close_date` after `open_date`
when set. A store has rows on `open_date <= date < close_date` and on no
other date. In the daily files only `labor_cost_pct` may be blank.

## Output contract (ETL to API)

Written to `data/processed/canonical/` and copied byte for byte into
the API repository's `app/fixtures/`.

| File | Columns (dtype) |
|---|---|
| `store_daily_metrics.parquet` | `date` (date32), `store_id` (int64), `total_sales` (float64), `transaction_count` (int64), `avg_basket_size` (float64), `labor_cost_pct` (float64) |
| `department_daily_metrics.parquet` | `date`, `store_id`, `department_id` (int64), `net_sales`, `transactions` (int64), `units_sold` (int64), `gross_margin_pct` (float64, a fraction) |
| `dim_stores.parquet` | `store_id`, `store_name`, `street`, `subdivision`, `city`, `zip` (int64), `county_fips` (int64), `trade_area_profile`, `sqft` (int64), `open_date` (string `YYYY-MM-DD`), `base_daily_revenue` (float64), `close_date` (string or null), `region` |
| `anomaly_flags.parquet` | `date`, `store_id`, `rule_id`, `actual_value`, `expected_low`, `expected_high`, `distance_from_band`, `severity_score` (float64), `severity_level` (`info`, `warning`, `critical`) |
| `detection_quality.json` | `global`, `by_anomaly_type`, `false_positive_rate`, `false_positives`, `negative_universe`, `flag_rate`, `total_flags`, `total_metric_rows`, `scored_rules`, `unscored_rules`, `unlabelled_outlier_store_days`, `scope`. `global` and the false-positive keys cover the three scored department rules only; `scope.thresholds_derived_from_this_data` and `scope.limits` state that the bands came from the training data. `scope.window` (`start`, `end`) and `scope.training_seed` (int or null) describe it. `holdout`, when present: `seed` (int), `window` (`start`, `end`), `thresholds_refit` (false), then every other top-level key above except `scope`, with the same meaning, for the holdout dataset. |

`(date, store_id, department_id)` is not unique in the department
parquet: the sim's `duplicate_row` anomaly repeats a row exactly, and
`department_coverage` flags those store-days. String values pass
through from the sim unchanged (`store_name` included).

## Detection rules

| rule_id | Grain | Fires when | Config keys |
|---|---|---|---|
| `revenue_band` | store-day | `total_sales / base_daily_revenue` outside `[ratio_lower, ratio_upper]` | `ratio_lower, ratio_upper` |
| `labor_pct_band` | store-day | `labor_cost_pct` outside the profile center ± `half_width_pp` | `bands_by_profile.*.{center, half_width_pp}` |
| `avg_ticket_band` | store-day | `avg_basket_size` outside the profile center ± `band_pct` | `bands_by_profile.*.{center, band_pct}` |
| `transactions_band` | store-day | `transaction_count / (base_daily_revenue / ticket center)` outside `[ratio_lower, ratio_upper]` | `ratio_lower, ratio_upper` |
| `yoy_comp` | store-day | sales over sales 364 days earlier (same weekday) outside `[ratio_lower, ratio_upper]` | `ratio_lower, ratio_upper` |
| `revenue_zscore_28d` | store-day | `|z|` of sales against the prior 28 rows for the store is at least the threshold | `window_days, min_history_days, zscore_threshold` |
| `department_coverage` | department to store-day | row count is not `expected_row_count`, or a `department_id` repeats | `expected_row_count, detect_duplicates, severity_level` |
| `gross_margin_band` | department to store-day | any department margin outside its band, `promotion` when the department has a promotion running that day, `regular` otherwise; reports the worst | `regular.{center, half_width}`, `promotion.{center, half_width}` |
| `department_reconciliation` | both | department `net_sales` sum differs from `total_sales` by more than `tolerance` | `tolerance, severity_level` |

Severity for the band rules and `gross_margin_band`: score =
distance past the band edge / half-width (infinite for a band of no
width); `info` up to 1, `warning` up to 2, `critical` above. Bands are
closed: a value on an edge does not fire. These rules build their bands
as arrays over the whole frame and pass them to one helper,
`_band_flags`, which holds the edge test, the distance and the ladder;
`gross_margin_band` then keeps the worst department per store-day, the
first one in the frame on a tie. `revenue_zscore_28d` uses `|z|`: `info` below
3, `warning` below 4, `critical` from 4. The two structural rules emit
a fixed severity from config. Closed days are skipped by the labor,
ticket and transactions rules; `yoy_comp` skips days with no row 364
days earlier; the z-score rule skips rows with fewer than 14 prior rows and
windows with zero spread. The 28-row window counts rows, not calendar
days, and mixes weekdays; its mean and sample deviation are summed from
the window's own values, so they do not depend on rows before it. A
store that opens later is judged by every band from its first day, by
the z-score from its 15th and by `yoy_comp` from day 364.

Thresholds can change by date. The optional `revisions` list in the
rules config gives each revision an `effective_from` date and the rule
blocks it changes; `rule_periods()` turns the config into consecutive
periods, each revision laid over the one before, keeping the keys it does
not name. The five band rules (`revenue_band`, `labor_pct_band`,
`avg_ticket_band`, `transactions_band`, `gross_margin_band`) are run per
period on the rows dated inside it. `yoy_comp` and the z-score rule read
earlier rows and the structural rules fit nothing, so they cannot be
revised. `transactions_band` always takes its ticket centers from the
original `avg_ticket_band` block. The one revision in force starts on
2026-01-01; the README explains it.

A chain fitted on its own data keeps its rules in
`config/chains/<chain>/detection_rules.yaml`, the same rules and shape
as `config/detection_rules.yaml` (fitted on the reference chain).
`rules_path_for_chain` picks it when the sim output's manifest names
that chain, and the reference file otherwise; `grocery_cli`, `detect_cli`
and `build_canonical_fixtures.py` all use it when no `--rules-path` is
given. `detect_cli` warns (`detection_rules_defaulted`) when the chain is
unknown or has no fit and the reference rules are used for it.

## Macro warehouse

| Table | Columns | Key |
|---|---|---|
| `raw.fact_economic_observations` | `series_id, series_name, date (TEXT), value, source` | `(series_id, date)` |
| `raw.dim_series` | `series_id, series_name, source, frequency` | `series_id` |
| `staging.stg_economic_observations` | `series_id, series_name, observation_date, value, source` | `(series_id, observation_date)` |
| `public_analytics.mart_inflation`, `mart_labor_market`, `mart_gdp` | `series_id, observation_date, series_name, value, source` | `(series_id, observation_date)` |
| `public_analytics.mart_economic_summary` | `series_id, series_name, source, latest_date, latest_value` | `series_id` |

On Postgres these tables are created by the Alembic migrations
(revision `0001`); the pipeline's own `CREATE ... IF NOT EXISTS` then
finds them in place. On SQLite each schema is a sibling database file
attached under the schema name, so the same SQL runs on both dialects. Staging is a table,
not a view, because SQLite cannot define a view across attached
databases. Domain routing is `MART_DOMAINS` in `src/config.py`; every
series reaches `mart_economic_summary`, whose `latest_date` and
`latest_value` are the newest observation that has a value (both are
null for a series with none).

Series: 10 FRED series fetched one request each (three quarterly:
`PCEC`, `PCECC96`, `GDPC1`), 13 BLS series in one batch request (the
quarterly Employment Cost Index and twelve monthly series, including the
eight food CPI indexes under `ERS_*` series names, the names the sim
engine's bundled realism fixture uses; the sim does not read this
database), and 8 annual ERS
food-price forecasts from one CSV whose URL is scraped from the ERS
landing page. The catalogs are in `src/config.py`.

## Errors

- `SimIngestError`: `SchemaValidationError` (missing column, bad cell,
  orphan store), `ReconciliationError` (missing file, a requested date
  with no folder, or the row-count rule), `DataQualityError` (the other validation rules). Every
  validation error carries `rule` and `path`.
- `DetectionError`: `DetectionConfigError` (YAML structure, missing
  rule or key, `bands_by_profile` not a mapping), `DetectionInputError` (missing or
  broken parquet, orphan store, store profile without a band, missing
  department metrics without the opt-out, department rules without
  promotions, a missing or malformed promotions.csv, history for a
  ranged run that stops short of the range).
- `DatabaseLoadError`: a load that would start before the loaded dates
  or leave a hole after them, `run-daily` on an empty database, a
  missing canonical file.

Each CLI catches its base class once, logs it and exits 1. `grocery_cli`
also treats database errors this way and records the failure in the
run's `ops.pipeline_runs` row.

## Logging

`configure_logging()` in `src/observability.py` sets up structlog and
routes stdlib logging through the same renderer: console output on a
terminal, one JSON object per line otherwise. `LOG_LEVEL` (default
`info`) and `LOG_FORMAT` (`console` or `json`) override this. The macro
pipeline adds `source`, `status`, `stage`, `series_id`, `error` and
`error_type` fields to its records.
Before a record is rendered, every string in it passes
`redact_secrets`: `api_key=` and `registrationkey=` values and the values
of `FRED_API_KEY` and `BLS_API_KEY` become `REDACTED`, whatever the level
or the logger.
