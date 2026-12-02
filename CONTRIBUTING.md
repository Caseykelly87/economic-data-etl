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
ruff check src tests scripts
mypy
python -m pytest -q --cov=src --cov-report=term-missing --cov-fail-under=90
```

The Postgres tests run when `TEST_DATABASE_URL` names a throwaway
database whose name ends in `_test` or starts with `test_`, for example
`postgresql+psycopg2://postgres:postgres@localhost:5432/etl_test`; they
drop and recreate the warehouse schemas in it.

If you touch `warehouse/` or the canonical files, also build the SQL
models in their own environment:

```bash
pip install -r requirements-warehouse.txt   # in a separate virtual environment
cd warehouse && dbt build --profiles-dir .
```

## Merging

Open a pull request against `main` using the template. CI must pass
before it is merged.
