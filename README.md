# Economic Data ETL

[![Tests](https://github.com/Caseykelly87/economic-data-etl/actions/workflows/test.yml/badge.svg)](https://github.com/Caseykelly87/economic-data-etl/actions/workflows/test.yml)

Two Python pipelines that share config, logging and CI:

- **Grocery pipeline.** Reads the daily CSV output of the
  [Knot Shore simulation engine](https://github.com/Caseykelly87/Knot-shore-grocery-simulation-engine)
  for a chain of stores (10 departments each; see [Chains](#chains)),
  checks it against a set of data quality rules, builds store-day and department-day parquet files, runs nine
  anomaly rules and scores them against the sim's injection log, both on
  the seed the thresholds were fitted on and on a holdout seed. The
  output in `data/processed/canonical/` is the frozen two-year reference
  that the [API](https://github.com/Caseykelly87/economic-data-api)
  bundles as its fixture data. The public
  [portal](https://knotshore.caseykelly.dev) is live on Vercel,
  reading the Cloud Run API and Neon Postgres, which the daily job in
  [knot-shore-platform](https://github.com/Caseykelly87/knot-shore-platform)
  loads. That job uses the same code to write each business date to
  Postgres (see [Grocery database](#grocery-database)).
- **Macro pipeline.** Pulls 10 FRED series, 13 BLS series (12 monthly,
  plus the quarterly Employment Cost Index) and 8 USDA ERS
  food-price forecasts, loads them into a raw, staging and mart layer
  (SQLite by default, Postgres through `DATABASE_URL`). The API serves
  the marts. The sim engine does not read this database: its realism
  layer reads a fixture it bundles, with the same columns and the same
  series names as `raw.fact_economic_observations`.

```
sim engine CSVs -> sim_cli (validate, transform) -> detect_cli (9 rules) -> canonical files
sim engine CSVs -> grocery_cli (same validate, transform, detect) -> Postgres grocery.* -> API -> portal
FRED / BLS / ERS -> extract -> transform -> raw -> staging -> marts -> API
grocery.* landing tables -> dbt on Postgres (warehouse/) -> staging views -> marts and tests
```

Details (module map, column contracts) are in
[docs/architecture.md](docs/architecture.md); the database schema, load
semantics and commands are in [docs/database.md](docs/database.md).

## Quick start

Python 3.12. Runtime dependencies are pinned in `requirements.txt`; the
test, lint and type-check tools are in `requirements-dev.txt`, which
includes the runtime file.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt   # or requirements.txt to only run the pipeline
```

### Grocery pipeline

One command builds all canonical files from a sim output tree:

```bash
python scripts/build_canonical_fixtures.py \
    --sim-output-root /path/to/sim/output \
    --output-dir data/processed/canonical
```

The committed files also carry a holdout evaluation. To rebuild them
exactly, generate two sim trees with the
[sim engine](https://github.com/Caseykelly87/Knot-shore-grocery-simulation-engine)
(run `init` and `backfill` with the same seed; the promotion schedule
depends on the `init` seed), then pass both:

```bash
# in the sim engine checkout
python -m knot_shore init --seed 42 --output ./out-seed42
python -m knot_shore backfill --seed 42 --output ./out-seed42
python -m knot_shore init --seed 43 --output ./out-seed43
python -m knot_shore backfill --seed 43 --output ./out-seed43

# in this repository
python scripts/build_canonical_fixtures.py \
    --sim-output-root /path/to/out-seed42 --training-seed 42 \
    --holdout-sim-output-root /path/to/out-seed43 --holdout-seed 43 \
    --output-dir data/processed/canonical
```

The committed files also carry a time-based holdout: a third tree,
generated with the training seed from 2025-12-02 (so the look-back
rules have a year of history) to 2027-11-30, scored on 2026-12-01 to
2027-11-30:

```bash
# in the sim engine checkout
python -m knot_shore init --seed 42 --output ./later-seed42
python -m knot_shore backfill --seed 42 --start-date 2025-12-02 --days 729 \
    --output ./later-seed42

# in this repository, added to the command above
    --time-holdout-sim-output-root /path/to/later-seed42 \
    --time-holdout-start 2026-12-01 --time-holdout-end 2027-11-30 \
    --fitted-through 2026-11-30
```

The holdout trees are read, never copied into the repository. Without
the holdout options the four parquet files come out the same and
`detection_quality.json` has no `holdout` or `time_holdout` block.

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

### Grocery database

The schema is managed by Alembic. Every command reads one variable,
`DATABASE_URL` (`postgresql://`, `postgres://` or
`postgresql+psycopg2://`; `sslmode` and other query parameters are kept):

```bash
export DATABASE_URL=postgresql://user:password@localhost:5432/knot_shore
alembic upgrade head                                   # schemas grocery, ops and the macro tables
python -m src.grocery_cli load-canonical               # the frozen window, from the committed files
python -m src.grocery_cli run-daily --sim-output-root /path/to/sim/output   # every missing date through yesterday
```

`backfill --start D --end D` loads a range from a sim tree in one
transaction, and `pending-dates` prints the dates `run-daily` would
load. A `run-daily` with nothing to load still refreshes `dim_stores`
from the sim's `init` output, whose manifest names the chain; output
that names no chain is not used. Each run records in `ops.pipeline_runs.chain_id` the chain its sim
output names (`load-canonical` records `reference-8`), detects with that
chain's rules, and is refused if the database already holds another
chain. History loaded before runs recorded their chain counts as
`reference-8`, the only chain loaded then; only a database with no
grocery history takes any chain. Detection reads only the 364 days of store rows before the dates
it loads, which is all the look-back rules use. Reloading a date inside the loaded window
also detects again the later dates whose look-backs read it, so the stored flags always equal
one batch run; `redetect --start D --end D` does the same for a range on purpose (with
`--dry-run`, it only reports). The landing tables have unique keys on store-day, flag and
row position; department rows keep the sim's duplicates. `backfill` and `run-daily` take `--trigger NAME` (or
`KS_RUN_TRIGGER`) and record what started the run in
`ops.pipeline_runs.trigger`: `cloud-scheduler`, `github-schedule`,
`manual` or `compose-rehearsal` from the daily job. Rows go in with `COPY`; on the frozen
window `load-canonical` takes 0.58 s and a one-batch `backfill` 1.74 s. [docs/database.md](docs/database.md) has the tables, the load
rules and how the database is tested against the canonical files.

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
{root}/manifest.json                               chain_id and chain_definition_sha256, read by the database load
```

`src/sim_ingest.py` is the only module that knows this layout and the
CSV format; it yields typed records. `src/sim_transform.py` turns
records into frames and never touches a file.

### Chains

The simulator generates a chain from a chain file: which stores, their
profile, size, base revenue and open date, and an optional close date. A
store has rows on `open_date <= date < close_date` and none outside it.
`dim_stores.csv` lists every store of the chain, including stores that
have not opened yet, with `street` (a street name, never a house
number), `subdivision`, `city`, `zip`, `county_fips` and `region`; a
chain without a places file leaves city, ZIP and county empty. Two
chains matter here:

- `reference-8`: the 8 stores the canonical files come from, every one
  open before 2024.
- `knot-shore`: the live chain, 20 stores trading on 2024-01-01 and two
  openings a year from 2024-04-22 (34 stores in its file).

Nothing in the pipeline counts stores, lists their ids or lists the
trade area profiles a store may have. A chain's rules file declares the
profiles it has bands for, and a store whose profile has no band stops
detection with an error naming the store and the profile. A chain with
a profile of its own needs its chain file and a rules file with that
profile's bands, passed as `--rules-path`; nothing in this repo changes.
`config/profiles/trade_area_profiles.csv` only sets the order the
dashboard lists trade areas in; a profile it does not list comes last.

### Data quality rules

`src/sim_validate.py` runs after parsing and before anything is
written. A failure stops the run with exit code 1 and a log line that
names the rule and the file. Earlier outputs are left as they were.

| Rule | Checks |
|---|---|
| `row_count_matches_source` | Each daily CSV, found by an independent recursive search, has as many data lines as rows were loaded from it. Catches files in folders the walker skips and rows the parser drops. |
| `date_matches_folder` | Every row's `date_key` equals the date of its `daily/YYYY/MM/DD` folder, and the folder is a real date. |
| `unique_store_day` | A `(date, store_id)` appears once in the store summaries. |
| `store_days_follow_open_dates` | Over the input's dates, every store in `dim_stores` has a row on each date it is open and none before its `open_date` or from its `close_date` on. |
| `department_store_days_match_summary` | The store-days in the department files equal those in the store summaries: no store-day without department rows, no department rows without a store row. |
| `non_negative_sales_and_counts` | Store sales and transactions, and department transactions and units, are present, finite and not negative. |

Parsing also enforces the required columns, typed cells, a field count
equal to the header's on every data row, that every `store_id` exists in
`dim_stores`, that every store has a valid open date and closes, if at
all, after it, and that the manifest's chain fields have the sim's
shape.

Two things are deliberately not rejected, because the sim injects them
and detection is measured on finding them: repeated department rows and
a single missing department on a store-day that has others. Repeated
`(date, store_id, department_id)` keys are logged as a warning with the
files named. Department `net_sales` may be
negative for the same reason (an injected integrity breach can push a
small department below zero).

### Outputs

The committed files in `data/processed/canonical/` are built from the
sim engine's default backfill of the `reference-8` chain (seed 42,
2024-01-01 to 2025-12-31, bundled realism fixture).

| File | Grain | Rows |
|---|---|---:|
| `store_daily_metrics.parquet` | store-day | 5,848 |
| `department_daily_metrics.parquet` | store-day-department | 58,421 |
| `dim_stores.parquet` | store | 8 |
| `anomaly_flags.parquet` | one row per rule firing on a store-day | 447 |
| `detection_quality.json` | evaluation summary: training, seed holdout, time-based holdout and per-rule floors | |

Net sales: $225,516,853.87 in 2024, $231,189,103.51 in 2025,
$456,705,957.38 for both years. The department file is 59 rows short of
8 x 10 x 731 because the sim drops a department on 88 store-days and
duplicates one on 29. Store transactions total 13,476,137. Department
units total 36,543,939 counting every row, and 36,529,014 once the 29
exact duplicate rows are dropped.

### Detection rules

Thresholds live in `config/detection_rules.yaml`, fitted on the
reference chain; the loader rejects a missing rule or a missing
threshold key, and detection rejects a store whose profile has no band.
A chain with a fit of its own keeps it
in `config/chains/<chain>/detection_rules.yaml` (the same rules and
shape, other values), and a load, `detect_cli` or
`build_canonical_fixtures.py` run whose sim output names that chain uses
it unless `--rules-path` says otherwise. `detect_cli` logs
`detection_rules_defaulted` when it falls back to the reference rules for
input that is not of the reference chain. `knot-shore` has one; its fit, clean-day flag rates and holdout are
in [config/chains/knot-shore/fit_report.md](config/chains/knot-shore/fit_report.md).
The table below is the reference chain's.

| Rule | Fires when | Band |
|---|---|---|
| `revenue_band` | daily sales / base revenue is outside the band | [0.749, 1.566] |
| `labor_pct_band` | labor cost % is outside the profile band | 0.1106 ± 0.0085, 0.1211 ± 0.0091, 0.1260 ± 0.0108 |
| `avg_ticket_band` | average basket is outside the profile band | $38.97 ± 7.0%, $28.71 ± 7.3%, $32.74 ± 7.5% |
| `transactions_band` | transactions / (base revenue / profile ticket center) is outside the band | [0.761, 1.602] |
| `yoy_comp` | a store's sales / the same store's sales on the same weekday 364 days earlier is outside the band (per store, so an opening is never growth here; the dashboard's chain yoy includes new stores, see warehouse/README.md) | [0.876, 1.245] |
| `revenue_zscore_28d` | sales are this many standard deviations from the mean of the store's previous 28 rows (each window's mean and deviation from that window alone) | 2.43 |
| `department_coverage` | a store-day does not have exactly 10 department rows, or repeats a department | |
| `gross_margin_band` | any department's gross margin is outside its band: promoted rows (department on promotion that day) vs regular rows | promoted [-0.111, 0.591], regular [0.262, 0.548] |
| `department_reconciliation` | department sales do not sum to the store total | within $1 |

Profile bands are listed suburban-family, urban-dense, value-market.
The first six read store-day metrics; the last three read the
department grain and emit one flag per store-day. The band rules carry
no day-of-week or seasonal adjustment.

A store that opens part-way through is judged by every band from its
first day: the bands are per profile or scaled by the store's own base
revenue. `revenue_zscore_28d` starts on its 15th day (14 prior rows) and
`yoy_comp` on day 364, when a row 364 days back exists.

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

### Threshold revision from 2026-01-01

The rules config can change band thresholds from a date on
(`revisions` in `config/detection_rules.yaml`). Each row is judged by the
thresholds in force on its own business date, so 2024-2025 keeps the
bands above and every canonical file is unchanged. One revision exists,
effective 2026-01-01, for `gross_margin_band` (regular band only),
`avg_ticket_band` and `labor_pct_band`.

Why. The sim's realism layer moves prices, margins and labor cost with
the economic series in its bundled fixture, which is real BLS data. From
January 2026 those series left the range the 2024-2025 bands were fitted
on:

- Cereals and bakery CPI (`ERS_CEREALS`) rose 1.34% from December 2025 to
  January 2026 (361.984 to 366.830). Center-store margin follows it,
  down to 0.2598 to 0.2608, just under the regular floor of 0.262, so
  almost every clean store-day got a `gross_margin_band` flag.
- Food-at-home CPI (`ERS_FOOD_HOME`) rose 1.65% from December 2025 to
  April 2026 and shelf prices follow it, so baskets sat above
  `avg_ticket_band` (mean basket $33.96 in 2025, $34.70 in 2026 to date).
- Average hourly earnings (`AVG_WAGES`) rose 1.05% over the same months,
  and labor share crept above `labor_pct_band` (mean 0.1205 in 2025,
  0.1225 in 2026).

The fixture ends at 2026-04 and later months reuse its last values, so
these levels stay flat from May 2026 until the fixture is refreshed.

What surfaced it is the clean-day flag rate: how often each rule fires
on store-days the sim did not inject anything into. In 2024-2025 that is
about 0.4 to 0.5 a month per value rule. With the original bands, 2026
ran far above it.

How. The same clean-day 0.1% tail method, on 2026-01-01 to 2026-11-30
(the latest full month) of the seed-42 sim output, with 2025 as history
(`derive_thresholds.py --start 2026-01-01 --end 2026-11-30`; the full
commands are in the config comment). New bands: regular margin
[0.259, 0.541] (was [0.262, 0.548]); ticket centers 40.35, 29.71 and
33.74 (were 38.97, 28.71, 32.74) with band_pct 0.065, 0.053 and 0.061;
labor centers 0.1135, 0.1251 and 0.1302 (were 0.1106, 0.1211, 0.1260)
with half-widths 0.0067, 0.0070 and 0.0081. The promotion margin band
stays: every clean 2026 store-day still fits in it. `transactions_band`
keeps the original ticket centers, so the revision does not move its
expected transaction count.

Result over 2026-01-01 to 2026-11-30, clean-day flags (seed 42 is the
fitted seed; seed 43 was not refitted):

| Rule | Seed 42 before | Seed 42 after | Seed 43 before | Seed 43 after |
|---|---:|---:|---:|---:|
| `gross_margin_band` | 1,914 | 0 | 2,203 | 0 |
| `avg_ticket_band` | 109 | 5 | 111 | 19 |
| `labor_pct_band` | 30 | 6 | 42 | 6 |
| `revenue_band` | 5 | 5 | 2 | 2 |
| `transactions_band` | 2 | 2 | 1 | 1 |
| `yoy_comp` | 7 | 7 | 9 | 9 |
| `revenue_zscore_28d` | 13 | 13 | 8 | 8 |
| Clean store-days | 2,518 | 2,518 | 2,531 | 2,531 |

The scored rules still find every injected anomaly in 2026 on both
seeds: seed 42 coverage 52/52, reconciliation 71/71, margin 31/31;
seed 43 coverage 61/61, reconciliation 50/50, margin 30/30. None of
them flags a clean store-day after the revision.

Limits. The fit drops injected store-days using the sim's injection
labels, which real data would not have; the real-world equivalent is a
fit on a trailing window of recent days. Eleven months is a short
window. On seed 43, `avg_ticket_band` fires on 0.75% of clean store-days
(19 of 2,531) where the method aims at about 0.2%, so the ticket band is
tighter than the method intends out of sample. `detection_quality.json`
is still the evaluation of the frozen 2024-2025 window and does not
include these figures. To reproduce a column:

```bash
python -m knot_shore init --seed 43 --output out43        # in the sim checkout
python -m knot_shore backfill --seed 43 --output out43 --start-date 2024-01-01 --days 1065
python -m src.sim_cli --input-root out43 --output-dir m43
python scripts/report_window_flags.py --metrics-dir m43 --sim-output-root out43 \
    --start 2026-01-01 --end 2026-11-30 [--rules-path <config without revisions>]
```

### What the evaluation measures

`scripts/evaluate_detection.py` reads the sim's `anomaly_log.csv`
(297 injected store-days: 111 `integrity_breach`, 88
`missing_department`, 69 `margin_outlier`, 29 `duplicate_row`). Nothing
in `src/` reads it. The thresholds were derived from this same labelled
data (seed 42), so `detection_quality.json` carries
`scope.thresholds_derived_from_this_data: true` and a `scope.limits`
text, which the printed report repeats. The report has two parts for
the training data, then the same figures for a holdout seed.

**Rules scored against injected anomalies.** Only the three department
rules have an injected counterpart. Each is judged on the types it
targets; "other" counts injected store-days of another type it flagged.

| Rule | Targets | Target store-days | True positives | Recall | False positives | Other |
|---|---|---:|---:|---:|---:|---:|
| `department_coverage` | missing_department, duplicate_row | 117 | 117 | 1.000 | 0 | 0 |
| `department_reconciliation` | integrity_breach | 111 | 111 | 1.000 | 0 | 0 |
| `gross_margin_band` | margin_outlier | 69 | 67 | 0.971 | 0 | 0 |

Together they flag 295 of the 297 injected store-days (recall 0.993)
and none of the 5,551 clean ones. The thresholds were set knowing which
store-days were injected and how large the injections are, so this is
a regression check on this sim, not an accuracy estimate for real data.
`department_reconciliation` counts an exact duplicate department row
once, so the 29 duplicated store-days are flagged by
`department_coverage` alone.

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

**Holdout.** The same rules config, not refitted, run over a sim
dataset generated with seed 43 over the same window and scored against
that dataset's own anomaly log (313 injected store-days: 133
`integrity_breach`, 93 `missing_department`, 60 `margin_outlier`, 27
`duplicate_row`). It is stored under `holdout` in
`detection_quality.json`.

| Rule | Target store-days | True positives | Recall | False positives |
|---|---:|---:|---:|---:|
| `department_coverage` | 120 | 120 | 1.000 | 0 |
| `department_reconciliation` | 133 | 133 | 1.000 | 0 |
| `gross_margin_band` | 60 | 60 | 1.000 | 0 |

Together they flag all 313 injected store-days and none of the 5,535
clean ones. The six unscored rules flag 61 clean store-days between
them, the same count as on the training seed.

What the holdout does and does not test. Seed 43 has different anomaly
counts, dates, stores and departments from seed 42, and its own sales,
so a threshold fitted to particular injected days or to seed 42's
clean-day spread would show it here. The sim uses the same 5% rate,
the same type weights and the same size ranges (integrity offsets of
$50 to $200 with a random sign; margin outliers at 1.05 to 1.30 times
net sales or a fixed 5% cost) for every seed, so the holdout says
nothing about other anomaly types, rates or sizes. Both sets of
figures are a regression check on this sim, not an accuracy estimate
for real data.

**Time-based holdout.** The bands were last fitted on data through
2026-11-30. The sim generated 2025-12-02 to 2027-11-30 with the training
seed; detection ran over the whole tree, so the look-back rules have
their history, and only 2026-12-01 to 2027-11-30 is scored. It is
stored under `time_holdout` in `detection_quality.json`, with the seed,
the window and `fitted_through`. The same rules, not refitted, flag all
147 injected store-days (57 coverage, 55 reconciliation, 35 margin) and
none of the 2,773 clean ones.

`labor_pct_band` flags 36 clean store-days, 13.0 per 1,000, above its
ceiling of 6. The sim raises labor cost 1.5% every January, so mean
labor share steps up in January 2027, and the band fitted on 2026 does
not include that step. The rule is left unrefit on purpose: refitting
it on the sim's 2027 would use up the holdout, and the live chain gets
its refit once real 2027 data exists. The other five value rules stay
between 0.0 and 4.0 per 1,000. This year tests the rules against the
sim's own drift (its yearly labor step, the realism fixture held flat
after April 2026), not against unknown real behaviour.

**Per-rule floors.** Each rule has its own floor, stored under `floors`
in `detection_quality.json` and checked for every data set under
`floor_checks`:

| Rule | Floor |
|---|---|
| `department_coverage`, `department_reconciliation` | recall at least 0.99, false-positive rate at most 0.001 |
| `gross_margin_band` | recall at least 0.95, false-positive rate at most 0.001 |
| each of the six value rules | at most 6 clean-day flags per 1,000 clean store-days |

The value rules' bands aim at about 2 per 1,000, so 6 catches a broken
or drifted rule, not normal noise. A scored rule with no injected
target in a data set has no recall to check and passes. A floor broken
on the training data or the seed holdout fails the build
(`build_canonical_fixtures.py` exits 4 and publishes nothing). The
time-based holdout is checked and shown as pass or fail but never fails
the build, because that year is where drift is expected to show; today
it fails on `labor_pct_band` only.

### Re-runs and failures

- Same input, same pinned dependencies: byte-identical parquet files.
  Parquet embeds the pandas and pyarrow versions, so different versions
  give different bytes.
- `sim_cli` runs every check before it writes, and each file goes to a
  temp name first and is then moved into place.
- `build_canonical_fixtures.py` builds everything in a hidden staging
  folder inside the output folder and moves the files in only after
  every step passes and every blocking floor holds. A failed step or a
  broken floor leaves the existing files untouched.

## Macro pipeline

1. **Startup.** Opens the database and reads, per FRED series, the
   latest date already loaded. That is the incremental watermark; a
   series with no rows, or an empty database, gets its full history.
2. **Extract.** One request per FRED series, one batch request for BLS,
   one CSV for ERS (its URL is scraped from the ERS landing page, with a
   fallback). Network errors, 5xx responses, 408 and 429 get up to three
   attempts with jittered backoff (a 429's `Retry-After`, up to a minute,
   is honoured); other 4xx responses fail at once. The FRED and BLS
   keys are masked in error messages and in every log line at every
   level, including the HTTP library's debug request lines that
   `--verbose` or `LOG_LEVEL=debug` turn on.
3. **Transform.** Each source becomes long-format rows
   (`series_id, series_name, date, value, source`), each dated at the
   first day of its period. FRED `.` and BLS `-` become NaN. BLS months
   (M01 to M12) and quarters (Q01 to Q04, the Employment Cost Index) are
   kept; the M13 annual average and other period codes are skipped. ERS
   gives one row per category and year, dated January 1: the published
   annual change where there is one, otherwise the midpoint of the
   forecast interval. `raw.dim_series.frequency` says which period each
   series uses (`SERIES_FREQUENCY` in `src/config.py`).
4. **Load.** Rows are classified as inserted, updated or unchanged
   against `raw.fact_economic_observations`, then staging and the four
   marts are rebuilt. The observation upsert, the series upsert and the
   rebuild are one transaction, so a failed rebuild leaves raw and the
   marts as they were.
5. **Failures.** Each FRED series, the BLS batch and the ERS file
   succeed or fail on their own. What succeeded is loaded; the run then
   exits 1 and lists every failed source. An ERS file in a layout the
   parser does not know fails with the columns it found, and one that
   parses to zero rows counts as a failure. A BLS answer that leaves out
   a requested series is a partial failure: the rest loads, BLS is
   marked `degraded` and each missing series is listed.
6. **Summary.** The last log line (`stage` `summary`) gives each
   source's status (`ok`, `degraded` or `failed`), the failed sources and
   every configured series that was answered but gave no rows. An empty
   series is a warning and also exits 1, unless it was allowed with
   `python -m src.main --allow-empty-series SERIES_ID`.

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
- If one batch holds the same `(series_id, date)` twice, the last row
  is kept.

## Warehouse (SQL models)

`warehouse/` is a dbt project on Postgres. Its sources are the
`grocery.*` landing tables; it builds staging views (schema
`grocery_staging`) and mart tables (schema `marts`). Three daily marts
(`store_day`, `department_day`, `exception_list`) are incremental: each
build rebuilds only the dates a newer pipeline run has written. Three
serving marts (`dashboard_summary`, `store_summary`,
`department_summary`) hold the final figures for the API's `/summary`
endpoints, one select per request. A store dimension, a fiscal calendar,
department margin by fiscal period and an anomaly summary complete it.
Every mart has an enforced contract. Business rules are dbt tests, for
example that the marts equal the landing tables to the cent, that an
incremental build equals a full rebuild, and that 2024 and 2025 net
sales equal the canonical totals. It needs its own environment:

```bash
python -m venv .venv-warehouse
.venv-warehouse/bin/pip install -r requirements-warehouse.txt   # Windows: .venv-warehouse\Scripts\pip
cd warehouse && DATABASE_URL=postgresql://... ../.venv-warehouse/bin/python run_dbt.py build
```

Lineage, tests and why it targets Postgres only are in
[warehouse/README.md](warehouse/README.md).

After a build, `python -m src.dbt_results record --results
warehouse/target/run_results.json --manifest warehouse/target/manifest.json`
(from the repository root, in the pipeline's environment) records the
build and every test's result in `ops.dbt_builds` and
`ops.dbt_test_results`, also for a build a failing test stopped. It
exits 1 with one log line when it cannot record (no results file, an
unreadable or older one, no migration 0007); the daily job only warns
then. See [docs/database.md](docs/database.md#dbt-build-results).

## Testing

What CI runs (`.github/workflows/test.yml`, Python 3.12), in two jobs:

```bash
# tests, with a postgres:16 service container
pip install -r requirements-dev.txt
ruff check src tests scripts migrations warehouse
mypy
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/etl_test \
    python -m pytest -q --cov=src --cov=scripts --cov-report=term-missing --cov-fail-under=90
# or on several processes; each worker creates its own database (etl_gw0_test, ...)
TEST_DATABASE_URL=... python -m pytest -q -n auto --dist loadfile
# dependency audit: fails on any advisory not in .github/pip-audit-allowlist.txt
pip install pip-audit==2.10.1
pip-audit --strict -r requirements-dev.txt
pip-audit --strict -r requirements-warehouse.txt

# warehouse, in its own environment, against a migrated and loaded database
DATABASE_URL=postgresql://postgres:postgres@localhost:5432/warehouse_test alembic upgrade head
DATABASE_URL=... python -m src.grocery_cli load-canonical
pip install -r requirements-warehouse.txt
cd warehouse && DATABASE_URL=... python run_dbt.py build
```

No test reaches the internet: HTTP is stubbed, or served by a local
server on 127.0.0.1 in `tests/test_key_logging.py`. The macro warehouse tests run
real SQL on in-memory SQLite. The Postgres tests (migrations, the macro
load, the grocery load) are skipped unless `TEST_DATABASE_URL` names a
database whose name ends in `_test` or starts with `test_`, so a plain
`pytest` needs no database. Under `-n`, each worker uses a database
named after the one in `TEST_DATABASE_URL` and creates it on first use,
so the role needs `CREATEDB`. The triage tests create the roles
`ks_reader` and `ks_app` when they are missing, so the role also needs
`CREATEROLE`, or to be a superuser as in CI; `--dist loadfile` keeps each file on one
worker, which keeps the two dbt build tests from sharing
`warehouse/target` at the same time. `ETL_FULL_DAILY_TEST=1` adds the test that
loads all 731 days one at a time (about 60 seconds); CI leaves it out and runs the shorter daily-load test that
covers both detection look-backs. A pull request that changes only Markdown or `docs/` skips the three jobs, and its `gate` check passes. See [__TESTING_NOTES.md](__TESTING_NOTES.md) for how the suite is
organised.

## How this was built

I built this project with AI coding assistance. I set the direction, made the design decisions and am responsible for the result.
