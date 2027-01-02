# Changelog

All notable changes to this project are recorded here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

The pipeline takes the simulator's chains: stores that open and close,
any number of them, and a chain id on every run. The canonical files are
regenerated for the reference chain (re-baseline below).

### Added
- A time-based holdout: `build_canonical_fixtures.py` and
  `evaluate_detection.py` take a tree generated with the training seed
  past the last fitted date (`--time-holdout-sim-output-root`,
  `--time-holdout-start`, `--time-holdout-end`, `--fitted-through`),
  detect over the whole tree and score only the window.
  `detection_quality.json` gains a `time_holdout` block (2026-12-01 to
  2027-11-30, fitted through 2026-11-30, thresholds not refit) beside
  the seed-43 holdout.
- Per-rule floors, stored under `floors` and checked under
  `floor_checks` for every data set: recall at least 0.99 for
  `department_coverage` and `department_reconciliation` and 0.95 for
  `gross_margin_band`, a false-positive rate at most 0.001 for each, and
  at most 6 clean-day flags per 1,000 clean store-days for each value
  rule.
- Unique keys on the landing tables (revision `0009`): `(date, store_id)`
  on store rows, `(date, store_id, rule_id)` on flags and
  `(date, line_no)` on all three daily tables, so a date written twice is
  refused. Department rows keep no natural key, because the sim's exact
  duplicates land as they arrive. The revision deletes nothing and fails
  on a database that already holds a duplicate.
- Reloading a date inside the loaded window detects again the later dates
  whose look-back windows read it (each store's next 28 rows, and the
  dates 364 days on) in the same transaction, and rewrites only the dates
  whose flags change, so the stored flags always equal one batch run.
  `python -m src.grocery_cli redetect --start D --end D` does the same
  for a range on purpose and prints the flag counts per rule before and
  after; `--dry-run` keeps nothing. The daily job never runs it.
- The `triage` schema (revision `0008`) for exception triage: workspaces,
  members (viewer or analyst), a status, acknowledgement and notes per
  flag of `marts.exception_list`, and an audit log written by triggers.
  Row-level security limits the API's `ks_app` role to the signed-in
  user's workspaces; `triage.start_demo` gives a visitor a 24 hour analyst
  sandbox (at most 50 live, each capped), `triage.demo_seats_left` says
  how many more can start, `triage.purge_expired_demos` deletes expired
  ones under the same lock, and `triage.orphaned_triage` lists triage
  rows whose flag the mart no longer holds. An update that changes
  nothing is skipped. Grants to `ks_app` are made only when the role
  exists, and refused when it could step around row-level security.
- `ops.dbt_builds` and `ops.dbt_test_results` (revision `0007`), and
  `python -m src.dbt_results record`, which writes a warehouse build and
  every test's result from dbt's `run_results.json` (and the model a
  generic test is attached to from `manifest.json`), also for a build a
  failing test stopped. It never records a build twice or a results file
  older than `--not-before`, keeps test rows for 90 days, stores no dbt
  message text, and exits 1 with the reason when it cannot record.
- Each run records the chain its sim output was generated for
  (`ops.pipeline_runs.chain_id`, revision `0005`, read from the sim's
  `manifest.json`); `load-canonical` records `reference-8`. A load of
  another chain than the database holds is refused; history with no
  recorded chain counts as `reference-8`, so only an empty database takes
  any chain.
- Per-chain detection rules: a chain with its own fit keeps it in
  `config/chains/<chain>/detection_rules.yaml`, which the load commands
  use when the sim output names that chain. `knot-shore` has one, fitted
  on its seed-42 clean store-days with the same method, with its fit,
  clean-day rates and seed-43 holdout in `fit_report.md` (scored rules
  recall 0.998, no false positives).
- `config/profiles/trade_area_profiles.csv`: the display order of trade
  area profiles, read by the warehouse as a seed.
- `marts.mart_builds`: one row per serving mart with the landing load
  its last build reflects and when it was built; the one-statement
  currency check is in `warehouse/README.md`.
- `dashboard_summary.store_days` (window and period rows) and
  `store_summary.is_open` (store rows).
- `derive_thresholds.py` also reports each profile's own ratio bands.
- `raw.dim_series.frequency` (revision `0006`): `monthly`, `quarterly` or
  `annual` for every configured series. Observations are dated at the
  first day of their period.
- `python -m src.main --allow-empty-series SERIES_ID` (repeatable): a
  series that may give no rows without failing the run.
- `.mailmap` shows the owner's older commit address as the noreply
  address.

### Changed
- The per-rule floors replace the one global floor (recall at least
  0.35, false-positive rate at most 0.10). A floor broken on the training
  data or the seed holdout now fails the canonical build (exit 4, nothing
  published); the time-based holdout is shown as pass or fail and never
  fails it. Today it fails on `labor_pct_band` (13.0 clean-day flags per
  1,000), because the sim raises labor cost 1.5% each January; the rule
  is left unrefit until real 2027 data exists.
- `combine_fact_tables` takes `frames` and `extra_frames`; the old names
  `fred_frames` and `bls_frame` no longer matched how the pipeline calls
  it.
- README: the portal link points at https://knotshore.caseykelly.dev, the
  portal's public address.
- Trade area profiles are data: the rules file declares the profiles it
  has bands for, there is no fixed list of profiles, and staging requires only that every store has a profile. A store
  whose profile has no band stops detection with an error naming the
  store and the profile. `config/profiles/trade_area_profiles.csv` only
  sets display order; an unlisted profile sorts last.
- dim_stores follows the simulator's columns: `street` (no house number)
  and `subdivision` replace `address`; `close_date` and `region` are
  added; city, ZIP and county may be empty. Revision `0005` renames the
  landing column and clears it until the next load; staging, `dim_store`
  and `store_summary` carry the new columns.
- The data quality rule `no_date_gaps` becomes
  `store_days_follow_open_dates`: a store has rows exactly on the dates
  it is open. The dbt test `assert_no_missing_store_days` becomes
  `assert_store_days_follow_open_dates` with the same rule.
- `revenue_zscore_28d` takes each window's mean and deviation from that
  window alone, and the daily load reads only the 364 days of history
  detection can use, so its read no longer grows with the database.
- Trade area rows count the stores open on the window's last day and
  share each day's sales among the stores open that day;
  `department_summary.total_stores` counts stores that traded;
  `store_summary` leaves out stores not open yet. On the frozen window
  every value is unchanged.
- The canonical totals dbt test checks the published totals of the chain
  the database holds (reference-8 or knot-shore).
- `exception_list` no longer carries `source_load_id` on every row (each
  build rewrote the whole table to stamp it); its first build after this
  change drops the column, and its watermark is its `mart_builds` row.
- `grocery_cli --rules-path` defaults to the chain's own rules.
- CI: the workflow token is read-only, actions are pinned to commits,
  `pip-audit` fails the build on any advisory not in
  `.github/pip-audit-allowlist.txt`, and the coverage gate covers
  `scripts/` as well as `src/`.
- CI starts on every pull request. A `changes` job lists the changed
  files with `git diff`, the three test jobs run unless all of them are
  Markdown or under `docs/`, and a `gate` job always runs and fails when
  a job it waits on failed or was cancelled. `gate` is the one check to
  require on `main`. Before, a pull request that changed only Markdown
  started no workflow, so a required check never reported.

### Removed
- `scripts/download_food_atlas.py`, a one-off download nothing read, and
  `openpyxl` and `et_xmlfile`, which only it needed.

### Fixed
- `department_reconciliation` counts an exact duplicate department row
  once, as staging does, so a duplicated row raises only the
  `department_coverage` flag instead of two. A repeated department whose
  values differ still counts twice and still fires.
- The macro refresh takes its dates in America/Chicago, as the grocery
  side does: the BLS end year, the date in a snapshot file name and the
  time in a series metadata file. Before, it used the runner's local
  clock, so on a UTC runner the two sides disagreed for six hours a day.
  The metadata time now carries its UTC offset.
- `run-daily` with no dates to load refreshes `dim_stores` from the sim
  output's store file when its manifest names a chain, after the same
  chain check as a load, and records that chain, so columns revision
  `0005` cleared are filled by the next run rather than the next new
  date. Output that names no chain is not used.
- The wage index (the quarterly Employment Cost Index) loads: BLS
  quarters Q01 to Q04 are dated 1 January, 1 April, 1 July and 1 October.
  It never loaded a row before, and nothing said so.
- A configured series that a source answers for but that gives no rows
  is named in the macro run summary (a warning) and makes the run exit 1
  unless it is allowed to be empty. A BLS answer that leaves out
  requested series marks BLS degraded, lists each missing series and
  exits 1; the series it holds still load.
- At debug level (`--verbose`, `LOG_LEVEL=debug`) the HTTP library logged
  the FRED request URL with the API key. The log formatter now masks the
  keys in every record at every level.
- A run with `--with-macro` records its committed dates, rows and chain
  on its row before the macro refresh, and an interrupt during the
  refresh closes the row as failed. Before, the row stayed `running`
  with no dates, so the next load could judge the chain from an older
  run.
- `mart_economic_summary` gives each series' newest observation that has
  a value. A newest observation loaded as NULL (FRED `.`, BLS `-`) used
  to show as an empty latest value.
- `detect_cli` and `build_canonical_fixtures.py` without `--rules-path`
  judge a sim tree by the rules of the chain its manifest names, and
  warn when they fall back to the reference rules. Before, they used
  the reference chain's bands for every tree without a word.
- Rate-limited (429) and timed-out (408) requests to FRED, BLS and ERS
  are retried like 5xx answers instead of failing at once; a 429's
  `Retry-After` is honoured up to a minute.
- A series' metadata file (`data/metadata/<source>_<id>_metadata.json`)
  is written to a temporary file that then replaces the old one, so a
  run stopped mid-write leaves the previous file. A file that cannot be
  read or parsed is treated as missing, with a warning naming it, so the
  series is fetched as new instead of failing on every run until the file
  is deleted.
- The macro load runs the observation upsert, the series upsert and the
  staging and mart rebuild in one transaction. Before, each step
  committed on its own, so a run that failed in the rebuild left the new
  raw rows behind marts built from the old ones.
- `non_negative_sales_and_counts` rejects an infinite value (an `inf`
  cell) as well as a negative or missing one. Before, infinity passed
  the check and reached the landing tables.

### Re-baseline
- Duplicate rows and detection floors: `anomaly_flags.parquet` drops the
  29 `department_reconciliation` flags on duplicated store-days (476 to
  447 flags, no other flag changes) and `detection_quality.json` gains
  `time_holdout`, `floors` and `floor_checks`; the reconciliation rule's
  other injected count goes from 29 to 0. Recall and false positives do
  not move. The store, department and store dimension files are
  byte-identical.
- The canonical files come from the simulator's `reference-8` chain.
  `dim_stores.parquet` has the new columns (`07bde615`);
  `anomaly_flags.parquet` (`793c9c11`) has the same 476 flags with 37
  z-score values changed in their last bits (at most 3.4e-14 relative).
  The store and department metric files and `detection_quality.json`
  are byte-identical. A test holds the files to the values pinned before
  the change.

## [1.2.0] - 2026-12-05

### Added
- Postgres schema under Alembic (`alembic.ini`, `migrations/`): revision
  `0001` for the macro warehouse tables, revision `0002` for the
  `grocery` landing tables (store, department and flag rows with
  `load_id` and `line_no`, `dim_stores`, `promotions`) and
  `ops.pipeline_runs`.
- `src/grocery_cli.py` with `load-canonical`, `backfill`, `run-daily`
  and `pending-dates`: writes the grocery output to Postgres, one
  transaction per load or per business date, records every run, and can
  run the macro refresh afterwards (`--with-macro`) without its failure
  failing the grocery load.
- Detection over a date range with the loaded rows as history
  (`detect_range`), equal to the batch run to the bit.
- Ranged ingest: the sim tree walkers and data quality rules can read
  only a given list of dates.
- `src/db.py`: one `DATABASE_URL` rule for every entry point; the three
  Postgres spellings run on psycopg2.
- Serving marts for the API's `/summary` endpoints: `dashboard_summary`,
  `store_summary` and `department_summary` hold the final figures (sums
  exact, averages and ratios rounded once) in rows told apart by a
  section column, so each endpoint is one select. `exposures.yml` names
  the endpoint that reads each mart.
- Incremental daily marts `store_day`, `department_day` and
  `exception_list`: a build deletes and rebuilds only the dates written
  by a run newer than the mart's latest `load_id`, so a date loaded again
  is rebuilt too, including one that no longer has any flags.
- `source_load_id` on every row of the serving marts and
  `exception_list`: the landing load each reflects, so a reader can tell
  a mart left behind by a build that stopped part way. Postgres tests
  run real dbt builds to check it (`KS_DBT_PYTHON`).
- Comparison periods (recent, prior, year earlier) as a SQL macro with a
  test on nine worked windows.
- Migration `0003`: index `(department_id, date)` on
  `grocery.department_daily_metrics`.
- Warehouse tests: the marts equal the landing tables to the cent, per
  date and per summary; an incremental build equals a full rebuild; the
  staging decimal casts change no landed value.
- Dated threshold revisions in the rules config (`revisions`), with one
  revision effective 2026-01-01 for the regular margin band and the
  ticket and labor bands, fitted on 2026 sim data. 2024-2025 keeps its
  bands; the canonical files are unchanged.
- `derive_thresholds.py --start/--end` and `scripts/report_window_flags.py`
  for fitting and checking thresholds on a date window.
- `KS_READ_ROLE` for the warehouse: each `dbt build` grants a read role
  select on the marts, usage on their schema and default select on mart
  tables created later.
- Postgres tests for the migrations and the grocery load, including the
  731-day day-by-day equality with the canonical files
  (`ETL_FULL_DAILY_TEST=1`), and `docs/database.md`.
- `ops.pipeline_runs.trigger` (revision `0004`): what started each run.
  `run-daily` and `backfill` take `--trigger NAME` or read
  `KS_RUN_TRIGGER`; the value is written when the run starts and appears
  in `run_started` and `run_finished`. Empty means none; anything but a
  1 to 32 character lower-case token is a usage error. The daily job
  sends `cloud-scheduler`, `github-schedule`, `manual` or
  `compose-rehearsal`.
- `pytest -n auto --dist loadfile` (pytest-xdist 3.8.0): each worker
  creates and uses its own test database.

### Changed
- Every warehouse mart has an enforced dbt contract.
- Warehouse staging types the labor and margin rates as `numeric(9, 4)`
  (money was already `numeric(14, 2)`) and keeps `load_id`; no mart reads
  a landing table directly.
- `store_day` replaces the two store-day marts `store_daily_sales` and
  `fct_store_daily_sales`. `department_summary` drops its calendar-month
  rows and gains period, store and day rows; its window rows keep their
  columns.
- The department id test checks a positive integer instead of a fixed
  list of ids.
- The warehouse runs on Postgres over the landing tables
  (`warehouse/run_dbt.py`, schemas `grocery_staging` and `marts`); the
  DuckDB target and its file sources are gone. `requirements-warehouse.txt`
  pins dbt-postgres.
- `requirements.txt` holds only runtime pins; test and lint tools are in
  `requirements-dev.txt`.
- `by_anomaly_type` in the evaluation counts a store-day as matched only
  when a rule that targets its type fired. The committed
  `detection_quality.json` is unchanged by this.
- The rules config must set `zscore_threshold`.
- Loads from a sim tree rewrite `grocery.promotions` only when the
  schedule differs from the stored rows, so a daily run no longer
  replaces the whole table for every date. `load-canonical` still leaves
  it empty; the first sim load fills it.
- The landing tables are loaded with `COPY` instead of row inserts,
  inside the same one-transaction delete and replace; the frozen window's
  `load-canonical` went from 1.73 s to 0.58 s and a one-batch `backfill`
  from 3.20 s to 1.74 s. Values are identical, except that a -0.0 now
  keeps its sign. A row the database refuses during `COPY` is reported
  like the insert path's errors: exit 1, error class and SQLSTATE on the
  run row, the date rolled back.
- The band rules and `gross_margin_band` run on arrays through one
  helper instead of row loops, with identical flags: one day's detection
  went from 0.123 s to 0.089 s and the whole window's from 0.71 s to
  0.39 s.
- The grocery load tests migrate once per module and truncate between
  tests instead of dropping and migrating around every test.

### Fixed
- A run that ends outside the handled errors (Ctrl-C, a missing file, a
  cancelled job) closes its `ops.pipeline_runs` row as failed; a row left
  at `running` by a dead process is closed as `abandoned` by the next run,
  and a second concurrent run exits 1.
- Rolling back the first migration no longer drops the macro schemas.
- Database errors are logged and stored as class and SQLSTATE only, and
  the run `detail` is capped at 500 characters.
- Empty FRED and BLS payloads parse to an empty typed frame instead of
  raising.
- `upsert_observations` keeps the last row when one batch repeats a key,
  instead of failing on the primary key.
- The warehouse trailing-average test resolves its probe days from the
  data, and the canonical totals test ignores years it does not list.
- The README's department units figure says it counts the duplicate
  rows.
- The ERS price outlook parses again. ERS publishes it in a long layout
  (hierarchy columns, then Attribute, Unit, Value), which used to parse
  to zero rows and fail the macro refresh on every run. Published annual
  changes and forecast midpoints become the eight `ERS_FORECAST_*`
  series; the beverages category's current name is mapped; an unknown
  layout fails with the columns it found. Discovery reads the outlook's
  main page, since the summary-findings page has no file links.

## [1.1.0] - 2026-11-29

### Added
- `warehouse/`: a dbt project on DuckDB that reads the five canonical
  files in place and builds staging views, a store dimension, a fiscal
  calendar, daily store sales with a trailing 28-day average, department
  margin by fiscal period and an anomaly summary, with generic and
  business-rule tests. Dependencies are pinned in
  `requirements-warehouse.txt`.
- Holdout evaluation: `evaluate_detection.py` and
  `build_canonical_fixtures.py` score a second sim seed with the fitted
  thresholds. `detection_quality.json` gains a `holdout` block (seed 43)
  and `scope.window` and `scope.training_seed`.
- Postgres integration tests for the macro load and mart build, run when
  `TEST_DATABASE_URL` names a test database.
- `mypy` over `src` and `scripts`, with pinned stubs.
- `CONTRIBUTING.md` and a pull request template.

### Changed
- `scope.limits` in `detection_quality.json` now says the thresholds are
  fitted on the training seed and reported on both seeds, and what the
  holdout does not test.
- CI lints `scripts/`, runs `mypy`, runs the Postgres tests against a
  service container, runs `dbt build`, and skips docs-only changes.

### Fixed
- `detect_cli.run()` raises `DetectionInputError` when given neither
  `dim_stores_path` nor `sim_output_root`, instead of a `TypeError`.
- The README's Postgres URL example names the psycopg2 driver.
- Two z-score docstrings gave the old threshold and lag.

## [1.0.0] - 2026-11-29

### Added
- Grocery pipeline: `sim_cli` reads the sim engine's daily CSV tree,
  checks it against data quality rules (row counts against the raw
  files, dates against folders, unique store-days, no missing
  store-days, non-negative sales and counts, department store-days
  matching store store-days) and writes store-day, department-day and
  store parquet files atomically.
- `detect_cli` with nine anomaly rules: six store-day value rules with
  bands derived from clean store-days, and three department rules,
  including a promotion-aware margin band.
- `evaluate_detection.py`: scores the three department rules against the
  sim's injection log and reports the six value rules as unlabelled
  outliers.
- `build_canonical_fixtures.py`: builds the five canonical files in a
  staging folder and publishes them only when every step succeeds.
- Macro pipeline: FRED, BLS and ERS extraction with retries, key
  redaction and change detection; an upsert into a raw layer; a staging
  table and four marts on SQLite or Postgres.
- Pinned dependencies, ruff and pytest with a 90% coverage floor in CI.
