# Grocery database

The grocery pipeline can write its output to Postgres as well as to the
canonical parquet files. The database load is a second sink on the same
ingest, validate and detect code (`src/sim_cli.py`,
`src/sim_validate.py`, `src/detect_rules.py`); nothing is computed a
second way. This page covers the schema, how a load behaves, the
commands, and how the database is tested against the canonical files.

## Connection

Every command reads `DATABASE_URL`. `postgresql://`, `postgres://` and
`postgresql+psycopg2://` are accepted and all run on the psycopg2
driver (`src/db.py`); query parameters such as `sslmode=require` are
passed through. Any other scheme stops the command with a message that
names only the scheme.

## Schema

Alembic owns every table (`alembic.ini`, `migrations/`). Revision
`0001` creates the macro warehouse (`raw`, `staging`,
`public_analytics`, described in [architecture.md](architecture.md));
it uses `IF NOT EXISTS`, so a database the macro pipeline has already
written to is adopted with its rows, and its downgrade does nothing, so
rolling it back never drops data it did not create. Revision `0002` creates the
following; `0003`, `0004` and `0005` add an index and columns, noted below.
Revision `0006` adds `raw.dim_series.frequency` (`monthly`, `quarterly`
or `annual`), which the macro pipeline fills for every configured series.
Revision `0007` adds `ops.dbt_builds` and `ops.dbt_test_results`
([dbt build results](#dbt-build-results)).
Revision `0008` adds the `triage` schema
([Exception triage](#exception-triage)). Revision `0009` adds the
unique keys of the three daily tables, noted below.

`ops.pipeline_runs`, one row per command run:

| Column | Type | Meaning |
|---|---|---|
| `run_id` | bigserial, primary key | Also the `load_id` on every row the run wrote |
| `started_at`, `finished_at` | timestamptz | `finished_at` is null only while the run is going |
| `status` | text | `running` while the command runs, then `succeeded` or `failed` |
| `business_date_from`, `business_date_to` | date | Dates the run committed; null when it loaded none |
| `rows_store`, `rows_department`, `rows_flags` | integer | Rows the run wrote |
| `macro_status` | text | `succeeded`, `failed` or `skipped` |
| `detail` | text | Why it failed (`interrupted by KeyboardInterrupt`, `interrupted by KeyboardInterrupt during the macro refresh`, `abandoned`, an error), or a note such as "up to date through 2026-12-01" |
| `trigger` | text, nullable (revision `0004`) | What started the run: `cloud-scheduler`, `github-schedule`, `manual` or `compose-rehearsal` from the daily job; null for `load-canonical`, for runs given none and for rows from before the column. A check holds it to 1 to 32 lower-case letters, digits, hyphens or underscores |
| `chain_id` | text, nullable (revision `0005`) | The chain the run's sim output was generated for, from its `manifest.json` (`reference-8` for `load-canonical`); null for output without a chain and for rows from before the column. The database holds the chain of its latest run that names one and succeeded or committed dates; with no such run, history that exists predates recorded chains and is `reference-8`; an empty database holds none. A load of another chain fails, and the run's `detail` names both chains. A check holds it to the sim's chain id rule |

`grocery` landing tables:

| Table | Columns, in order |
|---|---|
| `store_daily_metrics` | `date`, `store_id`, `total_sales`, `transaction_count`, `avg_basket_size`, `labor_cost_pct`, `load_id`, `line_no` |
| `department_daily_metrics` | `date`, `store_id`, `department_id`, `net_sales`, `transactions`, `units_sold`, `gross_margin_pct`, `load_id`, `line_no` |
| `anomaly_flags` | `date`, `store_id`, `rule_id`, `actual_value`, `expected_low`, `expected_high`, `distance_from_band`, `severity_score`, `severity_level`, `load_id`, `line_no` |
| `dim_stores` | `store_id` (primary key), `store_name`, `street`, `city`, `zip`, `county_fips`, `trade_area_profile`, `sqft`, `open_date`, `base_daily_revenue`, `subdivision`, `close_date`, `region` |
| `promotions` | `department_id`, `start_date`, `end_date` (inclusive), `load_id` |

- `dim_stores` holds every store of the chain, also stores that have not
  opened yet: a store trades on `open_date <= date < close_date` (a
  check holds `close_date` after `open_date`). `street` is a street name
  without a house number; revision `0005` renamed `address` to it and
  cleared it, and the next `run-daily` or load writes it, whether or not
  it has dates to load. `city`, `zip` and
  `county_fips` are null for a chain without places.
- Money and rates are `double precision`, so a value read back is the
  same float the parquet file holds. NaN (`avg_basket_size` on a day with
  no transactions, `labor_cost_pct` on a day with no sales) is stored as
  NULL.
- Unique keys (revision `0009`): `(date, store_id)` on
  `store_daily_metrics`, `(date, store_id, rule_id)` on `anomaly_flags`
  (the key triage uses for a flag), and `(date, line_no)` on all three
  daily tables, so a date written twice is refused. Department rows have
  no natural key: the sim injects exact duplicate department rows on
  purpose, landing keeps rows as they arrive and detection is measured
  on finding them; staging keeps one copy and tests its key. The
  platform's decision record on landing keys gives the reasoning. A
  duplicate is refused with the key's index named, and the load rolls
  back; the revision itself deletes nothing, so it fails on a database
  that already holds a duplicate, and reloading that date with
  `backfill` replaces its rows.
- Each daily table also has an index on `(date)` and on
  `(store_id, date)`; revision `0003` adds `(department_id, date)` on
  `department_daily_metrics` for reads of one department across every
  date. `load_id` references `ops.pipeline_runs`.
- `line_no` is the row's 0-based position within its date in the order
  the batch transform emits rows (store rows by store; department rows
  by store and department, duplicates in file order; flags by store and
  rule). `ORDER BY date, line_no` gives back the canonical file order.
- `zip` and `county_fips` are 5-character zero-padded text.
- `promotions` is the sim's chain-wide promotion schedule, the extra
  input the `gross_margin_band` rule needs. A load from a sim tree
  compares the tree's schedule with the stored rows inside its
  transaction and replaces the table only when they differ, so a daily
  run writes it at most once and `load_id` is the run that last changed
  it. `load-canonical` leaves it empty: the canonical files are
  detection output and hold no schedule, and that load runs no detection.
  The first load from a sim tree fills it. Nothing reads the table; it
  records the schedule detection used.

"Data through" is `max(date)` in `grocery.store_daily_metrics`; the
last run is the row with the highest `run_id`.

## dbt build results

Revision `0007`. `python -m src.dbt_results record` writes them from the
`run_results.json` dbt leaves in `warehouse/target/` after a build.

`ops.dbt_builds`, one row per recorded build:

| Column | Type | Meaning |
|---|---|---|
| `build_id` | bigserial, primary key | |
| `invocation_id` | uuid, unique | dbt's id for the build, so a build is recorded once |
| `load_id` | bigint, nullable, references `ops.pipeline_runs` | Newest landing load (`max(load_id)` of `store_daily_metrics`) when the build started; null when the landing tables were empty |
| `started_at`, `finished_at` | timestamptz | dbt's `invocation_started_at` and `generated_at` |
| `status` | text | `succeeded`, or `failed` when a test failed or errored or a model errored. A warning alone does not fail a build |
| `tests_pass`, `tests_warn`, `tests_fail`, `tests_error`, `tests_skipped` | integer | Tests by status |
| `models_ok`, `models_error`, `models_skipped` | integer | Models by status |
| `dbt_version` | text | |
| `recorded_at` | timestamptz | When the row was written |

`ops.dbt_test_results`, one row per test of a build:

| Column | Type | Meaning |
|---|---|---|
| `build_id` | bigint, references `ops.dbt_builds`, deleted with it | |
| `test_id` | text | dbt's unique id without `test.<project>.`; with `build_id`, the primary key |
| `test_name` | text | The test's name |
| `model` | text, nullable | The model a generic test is attached to (from `manifest.json`); null for a singular test or without the manifest |
| `status` | text | `pass`, `warn`, `fail`, `error` or `skipped` (a test downstream of a failure) |
| `failures` | integer, nullable | Failing rows as dbt counts them; null for a skipped test |
| `seconds` | double precision | How long the test ran |

- dbt's message text is not stored: for an errored test it can carry SQL
  and database text. It stays in the build's log.
- Checks hold the names to letters, digits, underscores (and dots in
  `test_id`), the statuses to their lists and the counts to zero or more,
  so a reader can show them without escaping.
- Each record deletes the test rows of builds that finished more than
  90 days before (`RETENTION_DAYS`); build rows are kept.

```bash
python -m src.dbt_results record --results warehouse/target/run_results.json \
    [--manifest warehouse/target/manifest.json] [--load-id N] [--not-before 2026-12-19T04:07:00Z]
```

- `--not-before` refuses a results file written before that time, so a
  file an earlier build left is never recorded as this one. The daily
  job passes the time the build started.
- `--load-id` is the newest load when the build started (the daily job
  reads it before the build); without it, the newest load now.
- A build already recorded (same invocation id) is left as it is: exit 0.
- Exit 1, with one `dbt_results_not_recorded` log event giving the
  reason: no results file, one that cannot be read or is not dbt's, one
  from an earlier build, tables not migrated yet, or a database error
  (logged as its class and SQLSTATE only). Exit 2 for a usage error.

## Exception triage

Revision `0008`. Signed-in users of the portal record, per workspace,
what they did about the flags in `marts.exception_list`: an
acknowledgement, a status and notes. Every change leaves an audit row.
Nothing in the pipeline reads these tables.

### Tables

| Table | Holds | Rules |
|---|---|---|
| `triage.workspaces` | `workspace_id` (uuid), `kind` (`main` or `demo`), `created_by`, `created_at`, `expires_at` | One `main` workspace, made by the migration, with no expiry; every `demo` workspace expires |
| `triage.members` | `workspace_id`, `user_id`, `role` (`viewer` or `analyst`), `added_at` | Primary key (`workspace_id`, `user_id`); `user_id` is the sign-in provider's user id |
| `triage.exception_triage` | the flag's key (`workspace_id`, `flag_date`, `store_id`, `rule_id`), `status`, `acknowledged_by`, `acknowledged_at`, `updated_by`, `updated_at`, `version` | Status `open`, `investigating`, `resolved` or `not_an_issue` |
| `triage.exception_notes` | `note_id`, the flag's key, `author_id`, `body` (1 to 1,000 characters), `created_at` | Belongs to a triage row; never changed |
| `triage.audit_log` | `audit_id`, `workspace_id`, `occurred_at`, `actor_id`, `action`, the flag's key, `old_value` and `new_value` (jsonb), `request_id` | Written only by triggers; never changed |

- A flag with no triage row is open. The key matches the mart's primary
  key (`date`, `store_id`, `rule_id`), with no foreign key: dbt rebuilds
  the mart by date (delete and insert), and a foreign key would block or
  erase triage rows on every rebuild. A new triage row must name a flag
  the mart holds at that moment (SQLSTATE `KS003` otherwise).
- `SELECT * FROM triage.orphaned_triage()` lists triage rows whose flag
  the mart no longer holds (a rule changed or a date was reloaded). They
  are kept. It is a function, not a view: on an empty database this
  migration runs before dbt creates the mart, and dbt's table swap on a
  full refresh would drop a view that depends on it.
- Triggers, not the caller, set `updated_by`, `updated_at`,
  `acknowledged_at`, `author_id` and `created_at`, and add 1 to
  `version` on every update that changes the status or the
  acknowledgement. An update that changes neither (the same status
  again, or a second acknowledgement) is skipped: it reports no row
  changed, leaves the row as it was, version and writer included, and
  writes no audit row. An update that names the
  version it read (`... WHERE version = :seen`) changes nothing when
  someone else wrote first. The first acknowledgement stays; an acknowledgement can only
  name the signed-in user.
- Audit actions: `created`, `acknowledged`, `status_changed`,
  `note_added`. `actor_id` is the signed-in user (`db:<role>` for a
  maintenance write made with no user set); `request_id` is the
  transaction's `app.request_id` when it is a plain token, otherwise
  null. An update or delete of an audit row raises an error, also for
  the owner; rows go only when their workspace is deleted.

### Who may do what

The API connects for triage as `ks_app`, which owns nothing in the
schema and has no `BYPASSRLS`, and names the user for one transaction:

```sql
SELECT set_config('app.user_id', :user_id, true),
       set_config('app.request_id', :request_id, true);
```

`true` keeps both settings inside the transaction, so a pooled
connection never carries one user into the next request. With no user
set, every policy denies. Row-level security then allows:

| Table | Viewer | Analyst |
|---|---|---|
| `workspaces` | read own workspaces | read own workspaces |
| `members` | read own rows | read own rows |
| `exception_triage` | read | read, insert, update |
| `exception_notes` | read | read, insert |
| `audit_log` | read | read |

Every policy also requires a role in the row's workspace, and a demo
workspace past its expiry counts as no workspace. `ks_app` has column
grants only: insert of the key, `status` and `acknowledged_by` on
`exception_triage` and update of `status` and `acknowledged_by`; insert
of the key and `body` on `exception_notes`. It has no delete anywhere and
no write to `workspaces`, `members` or `audit_log`. It reads the mart
through membership of `ks_reader`. The owner's default read grants do
not cover `triage`, so `ks_reader` and `ks_export` cannot read it.

`ks_app` is created by the owner with SQL, not on the Neon console's
Roles page: a role made there joins `neon_superuser`, which can read and
write every table. Neon takes only a plaintext password, so psql's
`\password` does not work there; set it with
`ALTER ROLE ks_app PASSWORD '<password>';`. The migration grants to
`ks_app` only when the role exists. For a role created after the
migration, run once as the owner:

```sql
SELECT triage.grant_app_role();
```

`grant_app_role()`, and so the migration, refuses with `KS005` and
grants nothing when `ks_app` is, or can act as, a superuser or a role
with `BYPASSRLS`, or owns, or can act as the owner of, the triage schema
or anything in it. The API makes the same check before it serves
triage.

### Demo workspaces

`SELECT triage.start_demo('analyst')`, run as the signed-in user, is the
only way into a demo. It makes a workspace that expires 24 hours later,
adds the user as its analyst, and seeds up to five recent flags with
example statuses and two notes. Called again by the same user while the
demo is live, it returns the same workspace.

| Limit | Value | When reached |
|---|---|---|
| Live demo workspaces | 50 | `start_demo` raises `KS002` |
| Triage rows per demo | 300 | the insert raises `KS001` |
| Notes per demo | 100 | the insert raises `KS001` |
| Audit rows per demo | 500 | the write that would add one raises `KS001` |

`start_demo` also raises `KS004` for a user who already belongs to a
workspace, `42501` with no user set and `22023` for any mode but
`analyst`. The main workspace has no limits.

`SELECT triage.demo_seats_left()` returns how many more demos can start
(0 to 50) and needs no user, so the portal can say the demo is full
before it creates a sign-in account.

`SELECT * FROM triage.purge_expired_demos()`, run as the owner, deletes
every demo workspace past its expiry (its members, triage rows, notes
and audit rows go with it) and returns the user ids that no longer
belong to any workspace, for deletion at the sign-in provider. It takes
the same lock as `start_demo`, so a user starting a demo while the purge
runs waits for it and is not returned. The daily job deletes only
accounts the demo sign-up made; anyone else is left in place.

### Error codes

| SQLSTATE | Meaning |
|---|---|
| `42501` | Not allowed: a policy, a missing grant, or a write to the audit log or a note |
| `KS001` | A demo workspace is at a limit |
| `KS002` | All 50 demo workspaces are in use |
| `KS003` | The mart holds no such flag |
| `KS004` | The user already belongs to a workspace |
| `KS005` | `ks_app` could step around row-level security; no grants made |

## How a load behaves

For a range of business dates, `src/grocery_load.py`:

1. reads only those date folders from the sim output tree, and stops if
   one is missing. Other folders in the tree are ignored: the sim's
   `run --date D` also writes the six days before `D` and the date a
   year earlier.
2. runs the data quality rules over those dates, with the open-date
   rule covering the whole requested range, and reads the chain from the
   tree's `manifest.json`; a chain other than the database's stops the
   load, and the chain's own rules config is used if it has one.
3. reads the store rows loaded in the 364 days before the range and
   runs the nine rules over that history plus the range, keeping the
   range's flags. Two rules look back: `yoy_comp` (the same weekday 364
   days earlier) and `revenue_zscore_28d` (the 28 rows before the day).
   The z-score takes each window's mean and deviation from that
   window's values alone, so older rows cannot change a flag and the
   read stays the same size as the database grows. `dim_stores.csv` and
   `promotions.csv` come from the sim tree. Each row is judged by the
   thresholds in force on its own date (the `revisions` in the rules
   config), the same as in a batch run. A revision dated inside an
   already loaded window does not change the flags of those dates until
   they are reloaded with `backfill`.
4. in one transaction, takes an advisory lock, deletes the range's rows
   from the three daily tables, bulk-loads the new ones with one `COPY`
   per table, upserts `dim_stores` and replaces `promotions` if the
   schedule changed. The `COPY` payload is CSV written by pandas, which
   prints every float in its shortest form that parses back to the same
   bits, with NaN as `\N` (NULL); a test compares it column by column
   with a row-by-row insert over the whole window. A row the database
   refuses fails the load like any other database error: the date rolls
   back, the command exits 1 and `detail` holds the error class and
   SQLSTATE (for example `DataError (InvalidTextRepresentation, SQLSTATE
   22P02)`), never the refused value.

A range that starts before the first loaded date, or after the day
after the last one, is refused: either would change the history that
dates already loaded were detected with, or leave a hole in it.
Replacing dates inside the loaded window is allowed. The later dates
whose look-back windows read a replaced date (each store's next 28
rows, and the dates 364 days on) are then detected again from the
database in the same transaction (`src/redetect.py`), and only the
dates whose flags change are rewritten: their flags are replaced and
every row of those dates takes the run's `load_id`, so the incremental
marts rebuild them, while store and department values stay. The run's
`detail` says how many dates changed and how many flags were added and
removed. After any sequence of loads the stored flags therefore equal
one batch detection over the stored rows. An append, which is what the
daily run does, has no later dates and does no extra work.

The commands record themselves in `ops.pipeline_runs`. The run row is
written and closed in its own transactions, so a failed load is
recorded even though its data rolled back. A command holds a
session-level advisory lock for its whole run, and a second command
started meanwhile exits 1 at once (`run_in_progress`). Because the lock belongs to the
session, the daily job and the migrations must use a direct (non-pooled)
connection; behind a transaction-mode pooler the lock would stay on a
pooled server connection. If a run ends any
other way (an unexpected exception, Ctrl-C, a cancelled job), in the
load or in the macro refresh, its row is closed as `failed` with the
dates it had committed before the error is raised again; the detail
names the macro refresh when it stopped there. Before the macro refresh
starts, the row already holds the committed dates, row counts and chain.
If even closing cannot happen (the process is killed or the database is
gone), the row stays `running` until the next command, which holds the
lock and so knows the owner is dead, closes it as `failed` with detail
`abandoned`; it still names the dates and chain that were loaded.

## Commands

From the repository root, with `DATABASE_URL` set:

```bash
alembic upgrade head

python -m src.grocery_cli load-canonical [--canonical-dir data/processed/canonical]
python -m src.grocery_cli backfill --sim-output-root R --start 2024-01-01 --end 2025-12-31 [--trigger NAME]
python -m src.grocery_cli run-daily --sim-output-root R [--through YYYY-MM-DD] [--with-macro] [--trigger NAME]
python -m src.grocery_cli pending-dates [--through YYYY-MM-DD]
python -m src.grocery_cli redetect --start YYYY-MM-DD --end YYYY-MM-DD [--dry-run] [--rules-path P] [--trigger NAME]
```

- `load-canonical` loads the four committed parquet files as they are,
  in one transaction, without running the sim or detection. It is the
  quickest way to seed a database with the frozen window.
- `backfill` loads a date range from a sim tree in one transaction.
- `run-daily` loads every date from the day after the last loaded one
  through `--through`, which defaults to yesterday in America/Chicago.
  Each date is its own transaction; the run stops at the first failure
  and keeps the dates before it. An empty database is refused: seed it
  with `load-canonical` or `backfill` first. Nothing to load is a
  success, and the run still upserts `dim_stores` from the sim output's
  `dimensions/dim_stores.csv` when its `manifest.json` names a chain
  (the sim's `init` writes both). The run records that chain, and a
  chain other than the database's fails the run as a load would.
  Without the store file, or with a manifest that names no chain (or
  none at all), `dim_stores` is left as it is and `detail` says why.
- `pending-dates` prints the dates `run-daily` would load as one JSON
  line, `{"start": "2026-11-30", "end": "2026-12-01", "days": 2}`, or
  nulls and 0, so a caller can generate them with the sim first.
- `redetect` detects a loaded date range again from the rows in the
  database, with the rules of the chain the database holds (or
  `--rules-path`), and rewrites the dates whose flags change, as a
  reload does for its later dates. It loads no store or department
  values, so its run row has no business dates; `rows_flags` is the
  flag rows it wrote and `detail` names the range and the changes. It
  prints one JSON line: the dates changed, flags added and removed, the
  flag count per rule before and after, and how many triage rows of the
  range no longer have their flag (they are kept, and show as orphans
  once the marts are rebuilt). `--dry-run` does the same inside one
  transaction that is rolled back, run row included, so nothing is
  kept. The range must lie inside the loaded dates, and a database
  without the promotion schedule (seeded only with `load-canonical`) is
  refused, because `gross_margin_band` cannot be judged without it. The
  daily job never runs it; it is started on purpose, for example after
  a change to the rules, and the marts are rebuilt afterwards.
- `--with-macro` runs the macro refresh (`python -m src.main`) after the
  grocery load and records its result in `macro_status`. A macro failure
  does not change the exit code. Without the flag `macro_status` is
  `skipped`.
- `--trigger NAME` (`backfill`, `run-daily`, `redetect`) records what started the
  run in the row's `trigger` column, written when the run starts so a
  failed run keeps it. Without the argument, or with a blank one, the
  command reads `KS_RUN_TRIGGER`; an empty value in both means no
  trigger, so a workflow can pass an input that is unset on scheduled
  runs. Anything but 1 to 32 lower-case letters, digits, hyphens or
  underscores is a usage error (exit 2) before the command touches the
  database; `start_run` applies the same rule for any other caller.
  `load-canonical` and `pending-dates` do not read the variable.
  The names the daily job sends:

  | Trigger | Run started by |
  |---|---|
  | `cloud-scheduler` | the Cloud Scheduler job dispatching the workflow |
  | `github-schedule` | the workflow's own GitHub cron |
  | `manual` | a dispatch from the Actions page |
  | `compose-rehearsal` | the local stack rehearsal |

Exit codes: 0 success, 1 a pipeline or database error (one
`grocery_load_failed`, `pending_dates_failed`, `redetect_failed`,
`database_config_failed`, `run_in_progress` or `run_bookkeeping_failed`
log event names it), 2 a usage error. A database error is logged, and stored in `detail`, as its error class,
the driver's class and the SQLSTATE only, never the driver's text (it
names the host and role and can carry the statement); `detail` is cut
to 500 characters. Logs
are structlog lines, JSON when stdout is not a terminal; `run_finished`
carries the run id, status, trigger and row counts (`run_started` the
run id and trigger).

The sim tree must come from the sim's bundled realism fixture, its
default (the sim reads no database).

## How equality with the canonical files is tested

`tests/test_detect_range.py` (no database) runs detection over the
committed metrics as a single range and day by day with the rows before
each day as history, and compares with the committed
`anomaly_flags.parquet` to the bit. It also shows that a history cut at
364 days or anywhere earlier gives the same flags to the bit, and that a
store opening later gets its z-score from its 15th day and its yoy
comparison from day 364.

`tests/test_grocery_load_postgres.py` runs against a real Postgres
(`TEST_DATABASE_URL`, a database named `*_test` or `test_*`). It
rebuilds the sim's daily CSVs from the canonical files
(`tests/canonical_tree.py`, every float written by `repr` so it parses
back to the same bits) and checks, reading the tables back with
`ORDER BY date, line_no`:

- a one-batch backfill of 2024-01-01 to 2025-12-31 equals the store,
  department and flag files exactly: 5,848, 58,421 and 447 rows;
- `load-canonical` equals them too;
- 2024 in one batch, then 2025-01-01 to 2025-02-15 through `run-daily`
  one day at a time, equals them over the whole span; those days need
  both look-backs and both rules fire in them;
- with `ETL_FULL_DAILY_TEST=1`, all 731 days loaded one at a time
  produce exactly the 447 committed flags and equal the files (about 60
  seconds);
- the `COPY` path leaves the same text in every column as a row-by-row
  insert of the whole window, including a flag with infinity and a
  17-digit value. The one difference: the driver sends -0.0 as the SQL
  expression `-0.0`, which Postgres evaluates to 0, while `COPY` keeps
  the sign the frame holds. No canonical value is -0.0;
- re-loading a date leaves every value and `line_no` unchanged and only
  moves `load_id`;
- a failure while writing a date's flags rolls the date back to its
  earlier rows and records the run as failed;
- `run-daily` fills every missing date, reads only its own dates from a
  tree that also holds year-ago, later and broken folders, stops at a
  date with no folder and keeps the dates before it, and refuses an
  empty database; with no dates to load it refreshes `dim_stores` from
  the sim's own `init` output (`tests/fixtures/sim_init/`), refuses
  another chain's, and leaves it alone for output that names no chain;
- a daily load reads exactly the 364 days of history before its date;
- each run records its chain, a load of another chain is refused, and a
  chain is detected with its own rules.


## Load and detection timings

Medians of five runs on the frozen window (2024-01-01 to 2025-12-31),
local Postgres 16, Python 3.12, a 2-core machine, before and after the
bulk load and the array band rules:

| Step | Row inserts, looped rules | `COPY`, array rules |
|---|---|---|
| `load-canonical` (5,848 + 58,421 + 476 rows, before the duplicate-row fix) | 1.73 s | 0.58 s |
| `backfill` of the window in one batch (ingest, detect, write) | 3.20 s | 1.74 s |
| Detection of the whole window in one pass | 0.71 s | 0.39 s |
| `run-daily` over the last 30 days, one transaction per date | 4.37 s | 3.46 s |
| Writing one date (8 + 80 rows + flags) | 0.008 s | 0.008 s |

A single date is too small for `COPY` to matter; it pays off on
backfills and canonical loads.

Detection reads the 364 days before the dates it loads. Each z-score
window's mean and deviation come from that window's values alone, so
where the read starts cannot move a bit; a running rolling sum, as
pandas computes one, carries rounding from the start of the series into
every later window and would.

Measured on this branch (one run each, local Postgres 16, Python 3.12, a
2-core machine; `knot-shore` and `reference-8` seed 42 loaded into empty
databases, then the dbt build):

| Step | reference-8 | knot-shore |
|---|---|---|
| `backfill` of 2024-01-01 to 2025-12-31 in one batch | 2.27 s (5,848 store-days) | 5.11 s (16,081 store-days) |
| `run-daily`, one date, history read bounded | 0.70 s | 0.64 s |
| `run-daily`, the next 30 dates | 3.38 s | 4.54 s |
| `dbt build`, full | 7.0 s | 11.1 s |
| `dbt build`, incremental after 31 new dates / after one | 6.1 s / 6.0 s | 7.6 s / 8.3 s |
| landing tables / marts / whole database | 8 MB / 9 MB / 25 MB | 21 MB / 22 MB / 51 MB |

## Marts built on these tables

The dbt project in `warehouse/` reads the `grocery` tables and writes
views to `grocery_staging` and tables to `marts`
([warehouse/README.md](../warehouse/README.md) has the lineage, the
tests and the query each API endpoint runs):

| Table | Grain | Built |
|---|---|---|
| `marts.store_day` | store, date | incremental by date |
| `marts.department_day` | store, date, department (exact duplicates dropped) | incremental by date |
| `marts.exception_list` | store, date, rule | incremental by date |
| `marts.dashboard_summary` | rows by `section` | in full each build |
| `marts.store_summary` | rows by `section` | in full each build |
| `marts.department_summary` | rows by `period_grain` | in full each build |
| `marts.dim_store`, `marts.dim_fiscal_date` | store; calendar day | in full each build |
| `marts.fct_department_margin_by_fiscal_period`, `marts.fct_anomaly_summary` | fiscal period and department; rule, store and month | in full each build |

The incremental marts use `load_id` as their watermark: a build rebuilds
every date written by a run newer than the newest `load_id` already in
the mart, so a date loaded again is rebuilt too (`exception_list` takes
its watermark from `marts.mart_builds`, so a load without flags moves
it). Each build of a serving mart (`dashboard_summary`, `store_summary`,
`department_summary`, `exception_list`) writes one row to
`marts.mart_builds`: the landing load it reflects and when it was built.
A value below `max(load_id)` of `grocery.store_daily_metrics` means the
mart is behind the landing tables; the one-statement check is in
[warehouse/README.md](../warehouse/README.md#how-a-reader-knows-a-mart-is-current).

## Checking a real sim tree by hand

```bash
# sim engine checkout, default realism fixture
python -m knot_shore init --seed 42 --output out42
python -m knot_shore backfill --seed 42 --output out42

# this repository, against a scratch database
export DATABASE_URL=postgresql://postgres@localhost:5432/verify_test
alembic upgrade head
python -m src.grocery_cli backfill --sim-output-root out42 --start 2024-01-01 --end 2024-01-01
python -m src.grocery_cli run-daily --sim-output-root out42 --through 2025-12-31
```

Then compare the tables with the canonical files the way
`assert_database_equals_canonical` in the test module does.
