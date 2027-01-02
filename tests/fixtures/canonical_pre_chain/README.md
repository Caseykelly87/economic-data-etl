# Canonical values before the chain change

The values of the committed canonical files as they stood before the
simulator read its stores from a chain file (sim `52263e3`, seed 42,
2024-01-01 to 2025-12-31). `tests/test_canonical_guarantee.py` holds
the current canonical files to them:

- `expected.json`: row counts and value digests
  (`tests/canonical_values.py`) of the store and department metric
  files, which must not change at all.
- `anomaly_flags.csv`: every flag, floats written with `repr` so they
  read back to the same bits. Keys and severities must stay equal;
  float values may move by at most 1e-12 relative. The 29
  department_reconciliation flags on store-days whose only fault is an
  exact duplicate department row are left out of the comparison: the
  rule now counts such a row once, so only department_coverage flags
  them.
- `dim_stores.csv`: the store dimension without its address column.
  Every column here must keep its values; only the address fields may
  change.
