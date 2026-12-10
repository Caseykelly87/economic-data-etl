# Four-profile chain fixture

A chain with a trade area profile the pipeline's config never names,
used by `tests/test_four_profile_chain_postgres.py` to show that a new
profile needs only a chain file and a rules file.

## Contents

```
chain.yaml               5 stores: one each of the three built-in profiles
                         and two of rural-edge, defined in this file;
                         store 5 opens on 2025-03-10
detection_rules.yaml     the reference bands plus rural-edge's
output/                  the sim's output for chain.yaml, 2025-03-01 to
                         2025-03-21: manifest.json, daily/, promotions/
                         and dimensions/dim_stores.csv
```

`output/` is the sim's files as written, less `dim_calendar.csv` and
`dim_departments.csv`, which the pipeline does not read.

## Regeneration

From the simulation engine's repo, with this folder as the chain:

```
python -m knot_shore init --chain <this folder> --output out
python -m knot_shore backfill --chain <this folder> --output out --start-date 2025-03-01 --days 21
```

Then copy `manifest.json`, `daily/`, `promotions/` and
`dimensions/dim_stores.csv` from `out/` into `output/`. The rural-edge
bands in `detection_rules.yaml` are centered on the labor share and
basket ranges of stores 4 and 5 in that output.
