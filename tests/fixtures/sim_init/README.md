# Sim init output

What the simulation engine's `init` writes for a chain and nothing else:
the output a daily run gets on a day with no dates to load.

```
reference-8/
  manifest.json              chain_id, chain_definition_sha256, global_seed,
                             no dates generated
  dimensions/dim_stores.csv  the chain's stores, with places
  promotions/promotions.csv  the chain-wide promotion schedule
```

`init` also writes `dimensions/dim_calendar.csv` and
`dimensions/dim_departments.csv`; the pipeline does not read them, so
they are left out.

## Regeneration

From the simulation engine's repo:

```
python -m knot_shore init --chain reference-8 --output out
```

Then copy `manifest.json`, `dimensions/dim_stores.csv` and
`promotions/promotions.csv` from `out/` into `reference-8/`.
