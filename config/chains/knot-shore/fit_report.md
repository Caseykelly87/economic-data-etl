# Detection fit: knot-shore

The thresholds in `detection_rules.yaml` next to this file, how they were
fitted and how they hold on data they were not fitted on. Same method as
the reference chain's bands (`config/detection_rules.yaml`, README "How
the thresholds were set"): clean store-days only, 0.1% tail on each side,
the smallest band of the rule's shape that holds that range, rounded
outward.

## Data

Simulator chain `knot-shore` (34 stores in its file; 20 trade on
2024-01-01, then two openings a year: 21 on 2024-04-22, 22 on 2024-10-07,
23 on 2025-03-24, 24 on 2025-09-15, 25 on 2026-04-13, 26 on 2026-10-19),
bundled realism fixture.

| Set | Seed | Window | Store-days | Clean store-days | Injected |
|---|---:|---|---:|---:|---:|
| fit, 2024-2025 bands | 42 | 2024-01-01 to 2025-12-31 | 16,081 | 15,253 | 828 |
| fit, 2026 revision | 42 | 2026-01-01 to 2026-11-30 | | 7,851 | |
| holdout | 43 | 2024-01-01 to 2025-12-31 | 16,081 | 15,261 | 820 |
| holdout, 2026 | 43 | 2026-01-01 to 2026-11-30 | | 7,885 | |

The holdout seed is 43, the seed the reference chain is held out on too.
Stores 1 to 8 of knot-shore produce the same rows as the reference
chain's stores for the same seed (checked on seed 43: every store and
department value equal), so the knot-shore holdout shares those
eight stores' rows with the reference holdout; it is still out of sample
for this fit, which used seed 42 only.

```bash
# simulator checkout
python -m knot_shore init --chain knot-shore --seed 42 --output ks42
python -m knot_shore backfill --chain knot-shore --seed 42 --output ks42
python -m knot_shore init --chain knot-shore --seed 42 --output ks42L
python -m knot_shore backfill --chain knot-shore --seed 42 --output ks42L --start-date 2024-01-01 --days 1065
# the same with --seed 43 for ks43 and ks43L

# this repository
python -m src.sim_cli --input-root ks42 --output-dir mks42          # and mks42L, mks43, mks43L
python scripts/derive_thresholds.py --metrics-dir mks42 --sim-output-root ks42
python scripts/derive_thresholds.py --metrics-dir mks42L --sim-output-root ks42L \
    --start 2026-01-01 --end 2026-11-30
```

## Fitted values against the reference chain's

| Rule | Reference chain (8 stores) | knot-shore |
|---|---|---|
| `revenue_band` | [0.749, 1.566] | [0.746, 1.570] |
| `transactions_band` | [0.761, 1.602] | [0.757, 1.590] |
| `yoy_comp` | [0.876, 1.245] | [0.869, 1.260] |
| `revenue_zscore_28d` | 2.43 | 2.46 |
| `labor_pct_band` suburban-family / urban-dense / value-market | 0.1106 ± 0.0085, 0.1211 ± 0.0091, 0.1260 ± 0.0108 | 0.1105 ± 0.0086, 0.1211 ± 0.0091, 0.1267 ± 0.0100 |
| `avg_ticket_band` | $38.97 ± 7.0%, $28.71 ± 7.3%, $32.74 ± 7.5% | $38.99 ± 7.1%, $28.74 ± 7.0%, $32.79 ± 7.7% |
| `gross_margin_band` regular, promotion | [0.262, 0.548], [-0.111, 0.591] | the same |
| 2026 revision: regular margin | [0.259, 0.541] | the same |
| 2026 revision: ticket | $40.35 ± 6.5%, $29.71 ± 5.3%, $33.74 ± 6.1% | $40.32 ± 6.9%, $29.64 ± 5.6%, $33.87 ± 6.4% |
| 2026 revision: labor | 0.1135 ± 0.0067, 0.1251 ± 0.0070, 0.1302 ± 0.0081 | 0.1141 ± 0.0072, 0.1249 ± 0.0071, 0.1296 ± 0.0082 |

The reference chain's bands carry over to the larger chain almost
unchanged: the profiles drive the same distributions, and the ratio bands
are scaled by each store's base revenue. Refitting moves a ratio bound by
0.015 at most (yoy upper) and the z-score threshold from 2.43 to 2.46.

## Per-profile ratio bands (reported, not used)

The revenue, transactions and yoy bands are one ratio band for the chain.
`derive_thresholds.py` also reports each profile's own band:

| Rule | Chain | suburban-family | urban-dense | value-market |
|---|---|---|---|---|
| `revenue_band` | [0.746, 1.570] | [0.744, 1.435] | [0.825, 1.357] | [0.736, 1.609] |
| `transactions_band` | [0.757, 1.590] | [0.758, 1.453] | [0.846, 1.369] | [0.738, 1.626] |
| `yoy_comp` | [0.869, 1.260] | [0.928, 1.239] | [0.905, 1.201] | [0.855, 1.299] |
| store-days (pairs for yoy) | 15,253 (6,909) | 7,083 (3,194) | 4,616 (2,084) | 3,554 (1,631) |

Per-profile bands would be tighter for urban-dense (a 17.5% drop in sales
would fire instead of 25.4%) and on the upper side for suburban-family.
They stay unused: the rules keep one ratio band so a store of any profile
is judged by the same shape, and changing that is a change to the rules,
not to a fit. With 3,500 to 7,000 store-days per profile the per-profile
tails are now stable enough to make that change later.

## Clean-day flags (unscored rules)

Flags on store-days the sim injected nothing into, per 1,000 clean
store-days; the method aims at about 2 per rule. "Reference" is the same
data judged by `config/detection_rules.yaml`.

| Window, seed | Rules | revenue | labor | ticket | transactions | yoy | z-score |
|---|---|---:|---:|---:|---:|---:|---:|
| 2024-2025, 42 (fit) | knot-shore | 2.03 | 1.70 | 1.90 | 2.10 | 1.51 | 1.77 |
| 2024-2025, 42 | reference | 2.29 | 1.90 | 2.10 | 1.97 | 1.77 | 2.43 |
| 2024-2025, 43 (holdout) | knot-shore | 0.92 | 2.49 | 1.44 | 0.72 | 1.05 | 2.03 |
| 2024-2025, 43 | reference | 1.18 | 2.49 | 1.77 | 0.66 | 1.44 | 2.36 |
| 2026, 42 (fit) | knot-shore | 1.53 | 1.78 | 1.66 | 0.51 | 1.66 | 2.93 |
| 2026, 42 | reference | 1.91 | 3.44 | 3.95 | 0.51 | 2.17 | 3.57 |
| 2026, 43 (holdout) | knot-shore | 0.76 | 1.65 | 2.28 | 0.13 | 2.54 | 1.90 |
| 2026, 43 | reference | 0.76 | 2.66 | 4.44 | 0.13 | 2.66 | 2.41 |

Counts behind the rates: `python scripts/report_window_flags.py
--metrics-dir mks42 --sim-output-root ks42 --start 2024-01-01 --end
2025-12-31 --rules-path <rules>` (and the other windows and seeds). The
2026 z-score rate on seed 42 (2.93) is above the aim: the z-score is not
revisable by date, so 2026 is judged by the 2024-2025 threshold.

## Scored rules and the holdout

`python scripts/build_canonical_fixtures.py --sim-output-root ks42
--training-seed 42 --holdout-sim-output-root ks43 --holdout-seed 43
--rules-path config/chains/knot-shore/detection_rules.yaml --output-dir
<scratch>` (the output is not committed):

| Set | department_coverage | department_reconciliation | gross_margin_band | Recall | False-positive rate |
|---|---|---|---|---:|---:|
| fit, seed 42 | 325 / 325 | 336 / 336 | 163 / 167 | 0.995 (824 / 828) | 0 / 15,253 |
| holdout, seed 43 | 333 / 333 | 326 / 326 | 159 / 161 | 0.998 (818 / 820) | 0 / 15,261 |
| 2026, seed 42 | 171 / 171 | 180 / 180 | 89 / 89 | 1.000 | 0 |
| 2026, seed 43 | 166 / 166 | 153 / 153 | 84 / 87 | 0.993 (403 / 406) | 0 |

The per-rule floors (README, Per-rule floors) hold on every set. These
sets were scored before department_reconciliation counted an exact
duplicate department row once; the fix removes no true positive, so the
recall figures stand. The missed margin outliers are the
known case: an injected negative margin on a promoted department that
stays above the promotion floor of -11.1% looks like a loss leader.

## A store that opens later

Every band applies from a new store's first day (bands are per profile
or scaled by the store's base revenue). `revenue_zscore_28d` starts on
its 15th day (14 prior rows), on a window of 14 to 28 rows until it has
28. `yoy_comp` starts on day 364, when the store has a row 364 days back.
`tests/test_detect_range.py` states both.
