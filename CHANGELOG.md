# Changelog

All notable changes to this project are recorded here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
