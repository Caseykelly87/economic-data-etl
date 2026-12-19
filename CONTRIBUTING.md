# Contributing

## Branches

Branch from `main` and name the branch for the work:
`feature/<what>`, `fix/<what>`, `refactor/<what>` or `docs/<what>`, for
example `fix/forward-fill-null-handling`.

## Commits

One logical change per commit, with a
[conventional commit](https://www.conventionalcommits.org/) prefix
(`feat`, `fix`, `refactor`, `test`, `docs`, `build`, `ci`, `data`) and
an imperative subject, for example
`fix: reject a detection run with no dim_stores source`. Use the body to
say why when it is not obvious. A change to the canonical files goes in
its own `data:` commit.

## Checks

Run what CI runs before opening a pull request (Python 3.12):

```bash
pip install -r requirements-dev.txt
ruff check src tests scripts migrations warehouse
mypy
python -m pytest -q --cov=src --cov=scripts --cov-report=term-missing --cov-fail-under=90
```

The Postgres tests run when `TEST_DATABASE_URL` names a throwaway
database whose name ends in `_test` or starts with `test_`, for example
`postgresql://postgres:postgres@localhost:5432/etl_test`; they drop and
recreate every schema the project owns in it. Set
`ETL_FULL_DAILY_TEST=1` as well to run the 731-day daily-load test
before a change to the load or to detection; CI leaves it out because it
takes about three minutes under coverage.

A schema change is a new Alembic revision in `migrations/versions/`,
never an edit to an applied one, with the contract test in
`tests/test_migrations_postgres.py` updated in the same change.

If you touch `warehouse/` or the landing tables, also build the SQL
models in their own environment against a migrated, loaded database:

```bash
pip install -r requirements-warehouse.txt   # in a separate virtual environment
DATABASE_URL=postgresql://... alembic upgrade head
DATABASE_URL=postgresql://... python -m src.grocery_cli load-canonical
cd warehouse && DATABASE_URL=postgresql://... python run_dbt.py build
```

## Merging

Open a pull request against `main` using the template. CI must pass
before it is merged.

Every pull request runs the Tests workflow. Its `changes` job lists the
files the pull request changes, and the test, warehouse and Windows jobs
are skipped when all of them are Markdown or under `docs/`. The `gate`
job always runs and fails when a job it waits on failed or was
cancelled; it is the one check to require on `main`.
