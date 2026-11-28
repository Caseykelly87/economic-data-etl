# Economic Data ETL

[![Tests](https://github.com/Caseykelly87/economic-data-etl/actions/workflows/test.yml/badge.svg)](https://github.com/Caseykelly87/economic-data-etl/actions/workflows/test.yml)

Two Python pipelines that share config, logging and CI:

- **Grocery pipeline.** Reads the daily CSV output of the
  [Knot Shore simulation engine](https://github.com/Caseykelly87/Knot-shore-grocery-simulation-engine)
  (8 stores, 10 departments), checks it against a set of data quality
  rules, builds store-day and department-day parquet files, runs nine
  anomaly rules and scores them against the sim's injection log. The
  output in `data/processed/canonical/` is what the
  [API](https://github.com/Caseykelly87/economic-data-api) serves and the
  [portal](https://knot-shore-portal.vercel.app) shows.
- **Macro pipeline.** Pulls 10 FRED series, 13 BLS series and 8 USDA ERS
  food-price forecasts, loads them into a raw, staging and mart layer
  (SQLite by default, Postgres through `DATABASE_URL`). The API serves
  the marts; the sim engine's optional realism layer reads the BLS food
  price indexes.

```
sim engine CSVs -> sim_cli (validate, transform) -> detect_cli (9 rules) -> canonical files -> API -> portal
FRED / BLS / ERS -> extract -> transform -> raw -> staging -> marts -> API
```

Details (module map, column contracts, warehouse tables) are in
[docs/architecture.md](docs/architecture.md).

## Quick start

Python 3.12. Dependencies are pinned in `requirements.txt`.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### Grocery pipeline

One command builds all canonical files from a sim output tree:

```bash
python scripts/build_canonical_fixtures.py \
    --sim-output-root /path/to/sim/output \
    --output-dir data/processed/canonical
```

The two steps it runs can also be run on their own:

```bash
python -m src.sim_cli --input-root /path/to/sim/output --output-dir data/processed

python -m src.detect_cli \
    --metrics-path data/processed/store_daily_metrics.parquet \
    --department-metrics-path data/processed/department_daily_metrics.parquet \
    --sim-output-root /path/to/sim/output \
    --output-dir data/processed
```

`detect_cli` needs either `--department-metrics-path` or
`--skip-department-rules`. The second runs only the six store-day rules
and logs a warning naming the three it skipped.

### Macro pipeline

Put the keys in a git-ignored `.env`:

```ini
FRED_API_KEY=...
BLS_API_KEY=...
# DATABASE_URL=postgresql://user:password@host:5432/economic_data   (default: SQLite in data/)
```

```bash
python -m src.main
```

## Grocery pipeline

### Input

```
{root}/daily/{YYYY}/{MM}/{DD}/store_summary.csv
{root}/daily/{YYYY}/{MM}/{DD}/department_sales.csv
{root}/daily/{YYYY}/{MM}/{DD}/anomaly_log.csv      read only by the evaluation script
{root}/dimensions/dim_stores.csv
```

`src/sim_ingest.py` is the only module that knows this layout and the
CSV format; it yields typed records. `src/sim_transform.py` turns
records into frames and never touches a file.

### Data quality rules

`src/sim_validate.py` runs after parsing and before anything is
written. A failure stops the run with exit code 1 and a log line that
names the rule and the file. Earlier outputs are left as they were.

| Rule | Checks |
|---|---|
| `row_count_matches_source` | Each daily CSV, found by an independent recursive search, has as many data lines as rows were loaded from it. Catches files in folders the walker skips and rows the parser drops. |
| `date_matches_folder` | Every row's `date_key` equals the date of its `daily/YYYY/MM/DD` folder, and the folder is a real date. |
| `unique_store_day` | A `(date, store_id)` appears once in the store summaries. |
| `no_date_gaps` | Each store has a row for every date between its own first and last date. |
| `non_negative_sales_and_counts` | Store sales and transactions, and department transactions and units, are present and not negative. |

Parsing also enforces the required columns, typed cells and that every
`store_id` exists in `dim_stores`.

Two things are deliberately not rejected, because the sim injects them
and detection is measured on finding them: repeated department rows and
missing departments. Repeated `(date, store_id, department_id)` keys are
logged as a warning with the files named. Department `net_sales` may be
negative for the same reason (an injected integrity breach can push a
small department below zero).

### Outputs

| File | Grain | Committed rows |
|---|---|---:|
| `store_daily_metrics.parquet` | store-day | 5,848 |
| `department_daily_metrics.parquet` | store-day-department | 58,424 |
| `dim_stores.parquet` | store | 8 |
| `anomaly_flags.parquet` | one row per rule firing on a store-day | |
| `detection_quality.json` | evaluation summary | |

The committed files cover 2024-01-01 to 2025-12-31. The department file
is 56 rows short of 8 x 10 x 731 because the sim drops a department on
83 store-days and duplicates one on 27.

### Detection rules

Thresholds live in `config/detection_rules.yaml`; the loader rejects a
missing rule, a missing threshold key or an unknown store profile.

| Rule | Fires when |
|---|---|
| `revenue_band` | daily sales are outside the store's base revenue ± 60% |
| `labor_pct_band` | labor cost % is outside the store profile's center ± 5 points |
| `avg_ticket_band` | average basket is outside the profile's center ± 20% |
| `transactions_band` | transactions are outside base revenue / profile ticket ± 45% |
| `yoy_comp` | sales over sales on the same weekday a year earlier (364 days) is outside a ratio band |
| `revenue_zscore_28d` | sales are 2.5 or more standard deviations from the store's previous 28 days |
| `department_coverage` | a store-day does not have exactly 10 department rows, or repeats a department |
| `gross_margin_band` | any department's gross margin is outside 15% to 62% |
| `department_reconciliation` | department sales do not sum to the store total within $1 |

The first six read store-day metrics; the last three read the
department grain and emit one flag per store-day. The band rules carry
no day-of-week or seasonal adjustment, which is why the revenue and
transaction bands are wide.

### What the evaluation measures

`scripts/evaluate_detection.py` is the only code that reads the sim's
`anomaly_log.csv`; nothing in `src/` imports it. It reports recall per
injected anomaly type, the false-positive rate over store-days with no
injection, and per rule: store-days flagged, true positives, false
positives and precision. Read the figures with these limits in mind:

- The sim injects four anomaly types: `integrity_breach`,
  `missing_department`, `margin_outlier` and `duplicate_row`. Each is a
  department-level problem with a department rule written for it.
- It injects no store-day value anomalies. The six value rules can only
  score a true positive when they land on an injected store-day (in
  practice a missing department, which lowers the store's sales), so
  their precision says how often they fire on ordinary days, not how
  well they catch real revenue or labor problems. Rules whose flags were
  all false positives are listed in the report under `scope`.
- The thresholds were set by someone who knew the injected sizes: the
  $1 reconciliation tolerance sits below the smallest injected $50
  breach, and the margin band sits inside the injected 0.95 and negative
  margins. High recall on these four types is expected by construction.
- A store-day counts as caught when any rule flags it, not only the rule
  meant for that anomaly type. `by_rule` shows which rule did.
- Recall at least 0.35 and false-positive rate at most 0.10 is a
  regression floor that catches a broken rule. It is not an accuracy
  claim.

### How the thresholds were set

Value bands are set to clear the observed range of the ratio they test
(for example sales over base revenue) across store-days with no
injected anomaly, with a margin, so ordinary weekends, holidays and
paydays do not fire. The `yoy_comp` band is reset from the regenerated
sim data by the same method: compute sales over sales 364 days earlier
for every non-injected store-day, take the observed range, widen it by
a margin and record the values and the command in the YAML comment. The
structural tolerances were chosen from the injected sizes, as above.

### Re-runs and failures

- Same input, same pinned dependencies: byte-identical parquet files.
  Parquet embeds the pandas and pyarrow versions, so different versions
  give different bytes.
- `sim_cli` runs every check before it writes, and each file goes to a
  temp name first and is then moved into place.
- `build_canonical_fixtures.py` builds everything in a hidden staging
  folder inside the output folder and moves the files in only after all
  three steps pass. A failed step leaves the existing files untouched.

## Macro pipeline

1. **Startup.** Opens the database and reads, per FRED series, the
   latest date already loaded. That is the incremental watermark; a
   series with no rows, or an empty database, gets its full history.
2. **Extract.** One request per FRED series, one batch request for BLS,
   one CSV for ERS (its URL is scraped from the ERS landing page, with a
   fallback). Network errors and 5xx responses get up to three attempts
   with jittered backoff; 4xx responses fail at once. The FRED key is
   masked in every log line and error message.
3. **Transform.** Each source becomes long-format rows
   (`series_id, series_name, date, value, source`). FRED `.` and BLS `-`
   become NaN; the BLS M13 annual average is skipped.
4. **Load.** Rows are classified as inserted, updated or unchanged
   against `raw.fact_economic_observations`, then staging and the four
   marts are rebuilt in one transaction.
5. **Failures.** Each FRED series, the BLS batch and the ERS file
   succeed or fail on their own. What succeeded is loaded; the run then
   exits 1 and lists every failed source. An ERS file that parses to
   zero rows counts as a failure.

### What is and is not idempotent

- Running twice with no upstream change loads nothing new: the upsert
  reports every row unchanged and the marts are rebuilt to the same
  contents.
- A raw JSON snapshot (`data/raw/{SOURCE}_{id}_{YYYY_MM_DD}.json`) is
  written only when the data changed. For FRED that means the
  `(date, value)` pairs; FRED's vintage stamps are ignored. The file
  name carries the run date, so a change on a new day adds a file.
- An incremental FRED run does not refetch observations before the
  watermark, so a revision to an older observation is not picked up.
  Pointing the pipeline at an empty database refetches everything.
- Inserts and updates are committed separately, so a crash during the
  load can leave it half done; the next run completes it.

## Testing

What CI runs (`.github/workflows/test.yml`, Python 3.12):

```bash
pip install -r requirements.txt
ruff check src tests
python -m pytest -q --cov=src --cov-report=term-missing --cov-fail-under=90
```

No test makes a network call or opens a live database: HTTP is
stubbed, and the warehouse tests run real SQL on in-memory SQLite.
Postgres-only paths (`CREATE SCHEMA`, the date cast in staging) are
not covered. See [__TESTING_NOTES.md](__TESTING_NOTES.md) for how the
suite is organised.

## How this was built

I built this project with AI coding assistance. I set the direction, made the design decisions and am responsible for the result.
