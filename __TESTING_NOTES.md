# ETL testing notes

How the suite is organised and what counts as a good test here.

## Conventions

Plain pytest: function-style tests, fixtures in `tests/conftest.py`,
`unittest.mock` only for network calls, on-disk CSV trees for the
grocery pipeline and in-memory SQLite for the macro warehouse, plus
Postgres files (below) that run only when a test database is given. Run
`python -m pytest --collect-only -q` for the current test count.

`python -m pytest -n auto --dist loadfile` runs the files on several
processes (pytest-xdist). `tests/postgres_support.py` gives each worker
its own database, named after the one in `TEST_DATABASE_URL`
(`etl_test` becomes `etl_gw0_test`) and created on first use; the
names still pass the throwaway-name guard
(`test_postgres_support.py`). `loadfile` keeps a file's tests on one
worker, so module fixtures are built once and the two dbt build tests
never share `warehouse/target` at the same time.

Tests are graded with three labels:

- **Business-correctness.** Asserts a value or outcome worked out from
  the input by hand or from a stated rule, not read off a previous run.
  Example: `test_cli_parquet_has_target_schema_and_values` checks
  `avg_basket_size == 87400.00 / 2300` for a row of the input CSV.
- **Structural.** Asserts shape: columns, dtypes, sort order. A cheap
  floor next to a value test, not a substitute for one.
- **Ceremony.** Only checks that nothing raised. Avoided on hot paths.

Recurring techniques: expected values derived from the fixture row,
cross-grain checks (department sales summing to the store total), and
SHA-256 comparison of repeat runs for determinism.

## Where the hot paths are tested

**Grocery pipeline**

- `test_sim_validate.py`: every data quality rule, each by breaking a
  copy of the happy fixture in one way and asserting exit code 1, the
  rule name and file in the log, and that nothing was written. Also the
  deliberate exceptions (repeated department rows and negative
  department sales and one missing department are accepted; a
  store-day with no department rows is not), an open store missing its
  first or last day or absent from every file fails, a store that opens
  or closes inside the window needs rows exactly on its open dates and a
  row outside them fails, and a failed run leaves earlier outputs
  byte-identical.
- `test_sim_ingest.py`, `test_sim_ingest_department.py`: the date-tree
  walk, parsing into typed records, required columns, missing files,
  and rows whose field count differs from the header.
- `test_sim_transform.py`, `test_sim_transform_department.py`:
  `avg_basket_size` with NaN for zero transactions, labor blanked on
  closed days, sort order, orphan stores.
- `test_sim_cli.py`: parquet values, byte-identical repeat runs,
  `dim_stores.parquet`, a dim file missing an output column.
- `test_detect_rules.py`: each rule's firing and skip conditions with
  hand-derived values, severity scoring, the same-weekday `yoy_comp`
  lookup, config validation (missing rule, missing threshold key, a
  missing margin band), a profile only the rules file names, stores
  whose profile has no band, and promoted department rows judged against the promotion band
  by department and date range.
- `test_detect_cli.py`, `test_detect_integration.py`: the anomalous
  fixture fires its expected `(date, store_id, rule_id)` set, the happy
  fixture fires nothing, repeat runs are byte-identical, and detection
  refuses to run without department metrics unless the opt-out is given,
  or with department metrics but no promotions file. Without
  `--rules-path` a tree is judged by its chain's own rules, and falling
  back to the reference rules gives a reason.
- `test_build_canonical_fixtures.py`: the end-to-end build (every
  input store-day and its sales published), the
  detection_quality.json keys the API reads, scored rules judged only
  on their target anomaly types, value-rule flags counted but never
  scored, the report text, and that a failing step leaves the existing
  canonical files byte-identical.
- `test_derive_thresholds.py`: the band-setting method on hand-built
  data: injected days excluded, the yoy pair needing both days clean,
  profile bands, and separate margin bands for promoted and regular
  rows.

**Macro pipeline**

- `test_extract.py`: change detection on `(date, value)` pairs, the
  watermark sent to FRED, a full fetch when no watermark is given, the
  FRED key absent from errors, retry (5xx, 408, 429 and `Retry-After`)
  and fast-fail on other 4xx, a half-written metadata file read as empty
  with a warning, and a failed metadata write leaving the old file.
- `test_key_logging.py`: the FRED and BLS fetches against a local HTTP
  server with logging at debug as `--verbose` sets it; the HTTP library's
  request lines are printed and no key is, on success and on 404 and 500.
- `test_transform.py`: parsed values for all three sources, missing
  value markers, BLS ordering, quarterly periods dated at the start of
  the quarter, the M13 and other skipped codes, ERS mapping, a frequency
  for every configured series.
- `test_load.py`: upsert statistics, NULL handling, idempotent table
  creation, the per-series watermark query, the series frequency filled
  on existing rows and on an old SQLite file.
- `test_marts.py`: domain routing, the summary mart (the newest
  observation that has a value), full refresh.
- `test_load_postgres.py`: the load and mart build on a real Postgres:
  schema creation, NaN stored as NULL, a re-run with unchanged rows
  reporting every row unchanged, revisions, the watermark, the date cast
  in staging and repeated mart builds. Marked `postgres`; skipped unless
  `TEST_DATABASE_URL` names a database whose name ends in `_test` or
  starts with `test_`, because each test drops and recreates the three warehouse schemas. CI
  runs it against a `postgres:16` service container.
- `test_migrations_postgres.py`: `alembic upgrade head` creates every
  table of the database contract with the exact columns, types, order,
  nullability and indexes (read from `information_schema`), adopts macro
  tables that already hold rows, and is a no-op the second time. The
  unique keys of revision `0009` refuse a second row on each key, keep
  exact duplicate department rows, come and go with their revision, and
  an upgrade over an existing duplicate fails and stays at `0008`.
- `test_triage_postgres.py`: the triage schema (revision `0008`) as the
  API reaches it, under `SET LOCAL ROLE ks_app` with the user set for one
  transaction: a matrix of viewer, analyst, non-member and no user against
  every read and write of the five tables; the user setting not outliving
  its transaction; one audit row per write with actor and request id; the
  audit log and notes refusing changes, also from the owner; the version
  bump and a stale update matching nothing; acknowledgements and writers
  that cannot be forged; a date rebuild of the mart keeping triage rows
  and `orphaned_triage()` listing the missing flag; demo sandboxes (seed,
  50 live, the 300, 100 and 500 caps, expiry, purge returning only users
  left with no workspace); `ks_reader` unable to read the schema; and the
  revision rolling back on its own. A table with the mart's contract
  columns stands in for `marts.exception_list`. It creates `ks_reader` and
  `ks_app` when missing.
- `test_redetect_postgres.py`: re-detection. A reload with one store's
  sales raised leaves the window's flags equal to one batch detection
  over the final rows, to the bit, and rewrites only the later dates
  whose flags change (with every row of those dates under the run's id);
  an unchanged reload or an append rewrites none; the dependent dates are
  each store's next 28 rows and the dates 364 days on, cut at the last
  loaded date and merged; `redetect` restores stale flags once, records
  its run, counts triage rows that lose their flag without deleting
  them, refuses a range outside the loaded dates and a database without
  the promotion schedule; `--dry-run` keeps nothing.
- `test_grocery_load_postgres.py`: the grocery database load. The
  database slice equals the canonical files to the bit after a one-batch
  load, after daily runs that need both detection look-backs, and (with
  `ETL_FULL_DAILY_TEST=1`) after all 731 days loaded one at a time;
  the `COPY` path writes what a row-by-row insert writes, column by
  column; re-loading a date changes only `load_id`; a failure mid-date
  rolls back; `run-daily` gap-fills and reads only its own dates from
  the sim tree, and only the 364 days of history before them; with no
  dates to load it refreshes `dim_stores` from the sim's real `init`
  output (`tests/fixtures/sim_init/`), refuses reference-8's on a
  knot-shore database and records the chain, and leaves `dim_stores`
  alone for output that names no chain; each run
  records its trigger, a failed one included, and the chain its sim
  output names; a load of another chain is refused, and each chain is
  detected with its own rules.
  The sim tree is rebuilt from the canonical files by
  `tests/canonical_tree.py`. The same guard as above applies. The
  module migrates once and truncates every owned table before each test
  (`clean_database`), falling back to a full reset when the database is
  not at the head revision. A rollback-per-test fixture would not test
  the same thing: the load opens its own connections, commits per date
  and holds a session-level advisory lock.
- `test_four_profile_chain_postgres.py`: a chain with a fourth trade
  area profile (`tests/fixtures/four_profile_chain/`: a chain file, the
  sim's output for it and a rules file) loads, passes the data quality
  rules and is detected with its own bands; rules without a band for the
  profile stop the load naming the store and profile; and every dbt
  model builds and passes its tests on it, the new profile sorting after
  the three the profiles seed lists. The dbt test needs `KS_DBT_PYTHON`
  as below.
- `test_grocery_load_copy.py`: the `COPY` payload without a database:
  floats parse back to the same bits, NaN is NULL, an empty string is
  not, and `line_no` restarts on each date.
- `test_detect_revisions.py`: dated threshold revisions. A row is judged
  by the band in force on its own date, a revision keeps the keys it does
  not name, `transactions_band` keeps the original ticket centers, bad
  revisions are config errors, and the shipped revision starts on
  2026-01-01 and leaves the earlier bands alone.
- `test_report_window_flags.py`: clean-day flag counts leave out injected
  store-days and stay inside the window.
- `test_detect_range.py`: detection over a range with earlier rows as
  history equals the batch run to the bit, for one range and for single
  days, with history cut 364 days back or anywhere earlier; the z-score's
  window statistics are the window's own; a store that opens later gets
  its z-score from its 15th day and its yoy comparison from day 364.
- `test_chain_input.py`: the sim's chain output: dim_stores columns in
  the sim's order, empty places, padded codes, open and close dates, and
  the manifest's chain fields.
- `test_chain_rules.py`: a chain with its own fit gets its own rules,
  with the reference rules' shape; every other chain gets the reference
  rules.
- `test_profiles.py`: `config/profiles/trade_area_profiles.csv` lists
  each profile once with its own display order, and the warehouse reads
  it as a seed.
- `test_canonical_guarantee.py`: the canonical files keep the values
  pinned in `tests/fixtures/canonical_pre_chain/` before the chain
  change: metrics bit for bit, flags with the same keys and severities
  and values within 1e-12 relative, the store dimension changed only in
  its address fields.
- `test_main.py`: the pipeline against SQLite with stubbed fetches: one
  failing FRED series, a failing BLS batch or an empty ERS parse still
  loads the other sources and exits 1; the second run uses the loaded
  watermark; the quarterly wage index loads at its quarter dates; a
  series that yields no rows is a summary warning and exits 1 unless
  `--allow-empty-series` names it; a series missing from a partial BLS
  answer marks BLS degraded and exits 1.

## Contract tests

- `test_sim_engine_contract.py` runs the ETL over a verbatim capture of
  sim output for 2024-07-01 (`tests/fixtures/sim_engine_contract/`,
  which also holds the seed-42 `promotions.csv`) and
  asserts exact values, the cross-grain sum and zero flags on a normal
  day. A failure after recapturing means the sim's output changed.
- `test_detect_structural_contract.py` runs the department rules over
  the committed canonical parquets and pins their flag counts, pins the
  per-rule counts of the committed `anomaly_flags.parquet`, and requires
  a fresh detection run over the committed metrics to equal that file.
  Those constants change whenever the canonical files are regenerated.
- `test_realism_series_contract.py` pins the series names the sim's
  bundled realism fixture uses (the sim reads no database).
- `test_build_canonical_fixtures.py` pins the `detection_quality.json`
  keys the API and portal read, including the `holdout`, `time_holdout`,
  `floors` and `floor_checks` blocks, checks that adding either holdout
  leaves the four parquets byte-identical, that the time-based holdout
  scores only its window, and that a floor broken on the training data
  or the seed holdout fails the build (exit 4) with the existing files
  unchanged while one broken on the time-based holdout does not.

- `test_detection_quality_counts.py` requires the per-rule flagged
  store-days in `detection_quality.json` to equal the committed flags,
  with a rule that never fired compared as 0.

The SQL models in `warehouse/` have their own tests, run by
`dbt build` against a loaded Postgres; see
[warehouse/README.md](warehouse/README.md).

## Known gaps

- The upsert commits inserts and updates separately; no test covers a
  crash between them.
- The column-order tests are structural; each sits next to a value
  test of the same function.
