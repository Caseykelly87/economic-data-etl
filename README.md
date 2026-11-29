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
    --promotions-path /path/to/sim/output/promotions/promotions.csv \
    --sim-output-root /path/to/sim/output \
    --output-dir data/processed
```

`detect_cli` needs either `--department-metrics-path` (with
`--promotions-path`) or `--skip-department-rules`. The second runs only
the six store-day rules and logs a warning naming the three it skipped.

### Macro pipeline

Put the keys in a git-ignored `.env`:

```ini
FRED_API_KEY=...
BLS_API_KEY=...
# DATABASE_URL=postgresql+psycopg2://user:password@host:5432/economic_data   (default: SQLite in data/)
```

```bash
python -m src.main
```

## Grocery pipeline

### Input

```
{root}/daily/{YYYY}/{MM}/{DD}/store_summary.csv
{root}/daily/{YYYY}/{MM}/{DD}/department_sales.csv
{root}/daily/{YYYY}/{MM}/{DD}/anomaly_log.csv      read only by the evaluation and threshold scripts
{root}/dimensions/dim_stores.csv
{root}/promotions/promotions.csv                   read by detection (gross_margin_band)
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
| `no_date_gaps` | Every store in `dim_stores` has a row on every date from the earliest to the latest date in the tree. |
| `department_store_days_match_summary` | The store-days in the department files equal those in the store summaries: no store-day without department rows, no department rows without a store row. |
| `non_negative_sales_and_counts` | Store sales and transactions, and department transactions and units, are present and not negative. |

Parsing also enforces the required columns, typed cells, a field count
equal to the header's on every data row, and that every `store_id`
exists in `dim_stores`.

Two things are deliberately not rejected, because the sim injects them
and detection is measured on finding them: repeated department rows and
a single missing department on a store-day that has others. Repeated
`(date, store_id, department_id)` keys are logged as a warning with the
files named. Department `net_sales` may be
negative for the same reason (an injected integrity breach can push a
small department below zero).

### Outputs

The committed files in `data/processed/canonical/` are built from the
sim engine's default backfill (seed 42, 2024-01-01 to 2025-12-31,
bundled realism fixture, engine commit 3e5769f).

| File | Grain | Rows |
|---|---|---:|
| `store_daily_metrics.parquet` | store-day | 5,848 |
| `department_daily_metrics.parquet` | store-day-department | 58,421 |
| `dim_stores.parquet` | store | 8 |
| `anomaly_flags.parquet` | one row per rule firing on a store-day | 476 |
| `detection_quality.json` | evaluation summary | |

Net sales: $225,516,853.87 in 2024, $231,189,103.51 in 2025,
$456,705,957.38 for both years. The department file is 59 rows short of
8 x 10 x 731 because the sim drops a department on 88 store-days and
duplicates one on 29. Store transactions total 13,476,137 and
department units 36,543,939.

### Detection rules

Thresholds live in `config/detection_rules.yaml`; the loader rejects a
missing rule, a missing threshold key or an unknown store profile.

| Rule | Fires when | Band |
|---|---|---|
| `revenue_band` | daily sales / base revenue is outside the band | [0.749, 1.566] |
| `labor_pct_band` | labor cost % is outside the profile band | 0.1106 ± 0.0085, 0.1211 ± 0.0091, 0.1260 ± 0.0108 |
| `avg_ticket_band` | average basket is outside the profile band | $38.97 ± 7.0%, $28.71 ± 7.3%, $32.74 ± 7.5% |
| `transactions_band` | transactions / (base revenue / profile ticket center) is outside the band | [0.761, 1.602] |
| `yoy_comp` | sales / sales on the same weekday 364 days earlier is outside the band | [0.876, 1.245] |
| `revenue_zscore_28d` | sales are this many standard deviations from the store's previous 28 days | 2.43 |
| `department_coverage` | a store-day does not have exactly 10 department rows, or repeats a department | |
| `gross_margin_band` | any department's gross margin is outside its band: promoted rows (department on promotion that day) vs regular rows | promoted [-0.111, 0.591], regular [0.262, 0.548] |
| `department_reconciliation` | department sales do not sum to the store total | within $1 |

Profile bands are listed suburban-family, urban-dense, value-market.
The first six read store-day metrics; the last three read the
department grain and emit one flag per store-day. The band rules carry
no day-of-week or seasonal adjustment.

### How the thresholds were set

One method for every band, in `scripts/derive_thresholds.py`:

1. Take the store-days the sim did not inject an anomaly into (5,551 of
   5,848; for `yoy_comp` the day 364 days earlier must be clean too).
2. Compute the statistic the rule tests, one value per store-day, per
   store profile where the rule is per profile. For `gross_margin_band`
   that is each store-day's lowest and highest department margin, taken
   separately over promoted and regular department rows.
3. Take the 0.1st and 99.9th percentiles (for the z-score rule, the
   99.8th percentile of |z|).
4. Set the smallest band of the rule's own shape that holds that range,
   rounded outward. Where the rule does not fix a center (revenue,
   transactions, yoy) the lower and upper bounds come from their own
   tails, so a 50% drop in sales or traffic fires.

So about 0.2% of ordinary store-days fall outside each value band by
design. A department row counts as promoted when `promotions.csv` has
a promotion for its department running that day; on the sim's data
that join agrees with the `promo_flag` column on every row. Routine
promotions, including the sim's below-cost loss leader at -11.02%, sit
inside the promotion band, while regular rows are held to the much
tighter regular band. An injected negative margin that lands on a
promoted department and stays above -11.1% still looks like a loss
leader and is missed (2 of 69 in this data). To reproduce:

```bash
python -m src.sim_cli --input-root /path/to/sim/output --output-dir /tmp/metrics
python scripts/derive_thresholds.py --metrics-dir /tmp/metrics \
    --sim-output-root /path/to/sim/output
```

The structural rules have no threshold to derive: 10 departments is
what the sim always emits, and the $1 reconciliation tolerance sits
below the sim's smallest injected breach of $50.

### What the evaluation measures

`scripts/evaluate_detection.py` reads the sim's `anomaly_log.csv`
(297 injected store-days: 111 `integrity_breach`, 88
`missing_department`, 69 `margin_outlier`, 29 `duplicate_row`). Nothing
in `src/` reads it. The thresholds were derived from this same labelled
data, so `detection_quality.json` carries
`scope.thresholds_derived_from_this_data: true` and a one-sentence
`scope.limits`, which the printed report repeats. The report has two
parts.

**Rules scored against injected anomalies.** Only the three department
rules have an injected counterpart. Each is judged on the types it
targets; "other" counts injected store-days of another type it flagged.

| Rule | Targets | Target store-days | True positives | Recall | False positives | Other |
|---|---|---:|---:|---:|---:|---:|
| `department_coverage` | missing_department, duplicate_row | 117 | 117 | 1.000 | 0 | 0 |
| `department_reconciliation` | integrity_breach | 111 | 111 | 1.000 | 0 | 29 |
| `gross_margin_band` | margin_outlier | 69 | 67 | 0.971 | 0 | 0 |

Together they flag 295 of the 297 injected store-days (recall 0.993)
and none of the 5,551 clean ones. The thresholds were set knowing which
store-days were injected and how large the injections are, so this is
a regression check on this sim, not an accuracy estimate for real data.
The regression floor (recall at least 0.35, false-positive rate at most
0.10) applies to these three rules only.

**Rules with nothing to score against.** The sim injects no store-day
value anomalies, so the six value rules have no true positives to
find. Their flags are unlabelled natural outliers, counted by whether
the store-day happened to be injected:

| Rule | Flagged store-days | Clean | Injected |
|---|---:|---:|---:|
| `revenue_band` | 19 | 12 | 7 |
| `labor_pct_band` | 64 | 11 | 53 |
| `avg_ticket_band` | 10 | 10 | 0 |
| `transactions_band` | 22 | 12 | 10 |
| `yoy_comp` | 18 | 12 | 6 |
| `revenue_zscore_28d` | 19 | 11 | 8 |

61 clean store-days are flagged only by these rules. All 53 labor flags
on injected days are missing-department days: the sim drops a
department's sales and recomputes labor cost % against the lower total,
which pushes it above the band.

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
