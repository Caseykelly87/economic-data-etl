"""Score anomaly flags against the sim engine's injection log.

This script is not part of the ETL package and, with
``derive_thresholds.py``, the only code in the repository that reads
``anomaly_log.csv``. Nothing under ``src/`` imports it, so detection
runs on operational data alone.

Two groups of rules
-------------------
* **Scored rules** have an injected counterpart, so true and false
  positives mean something:

  - ``department_coverage``: ``missing_department``, ``duplicate_row``
  - ``department_reconciliation``: ``integrity_breach``
  - ``gross_margin_band``: ``margin_outlier``

* **Rules with nothing to score against**: the six store-day value
  rules (``revenue_band``, ``labor_pct_band``, ``avg_ticket_band``,
  ``transactions_band``, ``yoy_comp``, ``revenue_zscore_28d``). The sim
  injects no store-day value anomalies. Their bands are set so about
  0.2% of clean store-days fall outside each one, and their flags are
  reported as unlabelled natural outliers, with a count of how many
  happened to land on injected store-days. They are not accuracy figures.

Limits
------
* Thresholds were derived with knowledge of which store-days were
  injected (``derive_thresholds.py`` excludes them), and the structural
  tolerances were chosen knowing the injected sizes. High recall on the
  four injected types is expected by construction; this is a regression
  check on this sim, not an accuracy estimate for real data.
* With a holdout (``--holdout-*`` options) the same rules config, never
  refitted, is scored on a second sim dataset generated with another seed
  over the same window. That seed has different anomaly counts, dates,
  stores and departments and its own clean-day distribution, so it tests
  against fitting to specific injected instances. It does not test other
  anomaly types, rates or magnitude ranges: the sim uses the same 5% rate,
  type weights and size ranges for every seed.
* With a time-based holdout (``--time-holdout-*`` options) the same rules
  config is scored on dates after the last date any threshold was fitted
  on (``--fitted-through``), generated with the training seed. It tests
  how the rules hold as the sim drifts over time (its yearly labor cost
  increase, store openings), not against unknown real behaviour.
* Matching is per store-day.

Report keys
-----------
* ``global``, ``by_anomaly_type``, ``false_positive_rate``,
  ``false_positives``, ``negative_universe``: scored rules only. Recall is
  the share of injected store-days flagged by at least one scored rule;
  the false-positive rate is the share of clean store-days flagged by at
  least one scored rule. ``by_anomaly_type`` counts an injected store-day
  of a type as matched only when a scored rule that targets that type
  flagged it.
* ``scored_rules``: per rule, its target anomaly types, target
  store-days, true positives (flagged target store-days), recall, false
  positives (flagged clean store-days) and other injected store-days it
  flagged.
* ``unscored_rules``: per rule, store-days flagged, how many were clean
  and how many were injected.
* ``unlabelled_outlier_store_days``: clean store-days flagged only by
  unscored rules.
* ``scope``: the injected types present, the two rule lists, the
  matching unit, the ``window`` (first and last date), the
  ``training_seed`` (null when not given),
  ``thresholds_derived_from_this_data`` (true: they are fitted on the
  training data) and a ``limits`` string, which the printed report
  repeats.
* ``total_flags``, ``total_metric_rows``, ``flag_rate``: all rules.
* ``holdout`` (only with the holdout options): ``seed``, ``window``,
  ``thresholds_refit`` (false), then every key above except ``scope``,
  with the same meaning, computed on the holdout dataset against its
  own anomaly log.
* ``time_holdout`` (only with the time-holdout options): ``seed`` (the
  training seed), ``window``, ``fitted_through``, ``thresholds_refit``
  (false), then the same keys as ``holdout``, computed on the window's
  store-days only. Detection runs over the whole tree so the look-back
  rules have their history; flags, store-days and injections outside the
  window are left out of the figures.
* ``floors``: each scored rule's minimum recall and maximum
  false-positive rate, the ceiling on clean-day flags per 1,000 clean
  store-days for each unscored rule, and ``blocking_data_sets``.
* ``floor_checks``: for ``training`` and, when present, ``holdout`` and
  ``time_holdout``, whether the data set blocks the build
  (``blocks_build``), whether every check passed (``passes``) and, per
  rule, each check's ``value``, its limit (``at_least`` or ``at_most``)
  and ``passes``. A scored rule with no target store-days has a null
  recall, which passes.

Exit code: 0 when every floor holds on the training data and, when given,
on the seed holdout; 1 otherwise. The time-based holdout is checked and
reported but never changes the exit code, because that year is where
drift is expected to show. The JSON is written in every case. 2 for a
usage error, including a seed holdout whose window differs from the
training window or a time-based holdout that starts on or before the
fitted-through date.

How to run::

    python scripts/evaluate_detection.py \\
        --flags-path data/processed/canonical/anomaly_flags.parquet \\
        --anomaly-log-path /path/to/anomaly_log.csv \\
        --metrics-path data/processed/canonical/store_daily_metrics.parquet \\
        [--training-seed 42 --holdout-seed 43 --holdout-flags-path ... \\
         --holdout-metrics-path ... --holdout-anomaly-log-path ... \\
         --time-holdout-flags-path ... --time-holdout-metrics-path ... \\
         --time-holdout-anomaly-log-path ... --time-holdout-start 2026-12-01 \\
         --time-holdout-end 2027-11-30 --fitted-through 2026-11-30]

``scripts/build_canonical_fixtures.py`` passes all of these itself.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from src.schemas import RULE_IDS  # noqa: E402

# Rules with an injected counterpart, and the anomaly types each targets.
SCORED_RULES: dict[str, tuple[str, ...]] = {
    "department_coverage": ("missing_department", "duplicate_row"),
    "department_reconciliation": ("integrity_breach",),
    "gross_margin_band": ("margin_outlier",),
}
UNSCORED_RULES: tuple[str, ...] = tuple(r for r in RULE_IDS if r not in SCORED_RULES)

LIMITS = (
    "The thresholds were derived from this same labelled sim data, with the "
    "injected store-days excluded, so these figures are a regression check on "
    "this sim, not an estimate of accuracy on real data."
)
LIMITS_WITH_HOLDOUT = (
    "The thresholds were fitted on the training seed's labelled sim data, with "
    "the injected store-days excluded, and are reported on that data and on a "
    "holdout seed they were not fitted on. The holdout has different anomaly "
    "counts, dates, stores and departments and its own clean-day distribution, "
    "so it tests against fitting to specific injected instances. It does not "
    "test other anomaly types, rates or magnitude ranges: the sim uses the same "
    "5% rate, type weights and size ranges for every seed. Both sets of figures "
    "are a regression check on this sim, not an estimate of accuracy on real "
    "data."
)

# Keys of a full report that the holdout block repeats, with the same meaning,
# for the holdout dataset.
HOLDOUT_KEYS: tuple[str, ...] = (
    "global", "by_anomaly_type", "false_positive_rate", "false_positives",
    "negative_universe", "flag_rate", "total_flags", "total_metric_rows",
    "scored_rules", "unscored_rules", "unlabelled_outlier_store_days",
)

# The time-based holdout's caveat, added to the limits text when it is present.
LIMITS_TIME_HOLDOUT = (
    "The same thresholds, not refitted, are also reported on the training "
    "seed's dates after {fitted_through}, the last date any of them was fitted "
    "on. That year tests how the rules hold as the sim drifts over time, such "
    "as its yearly labor cost increase; it is the sim's own drift, not unknown "
    "real behaviour, and its floor checks are shown without failing the build."
)

# Per-rule floors. A scored rule must find at least ``min_recall`` of its
# target store-days and flag at most ``max_false_positive_rate`` of the clean
# ones. An unscored rule may flag at most ``max_clean_flags_per_1000`` clean
# store-days per 1,000; its bands aim at about 2, so 6 catches a broken or
# drifted rule, not normal noise. The training data and the seed holdout
# block the build; the time-based holdout is checked and shown only.
FLOORS: dict[str, Any] = {
    "scored_rules": {
        "department_coverage": {"min_recall": 0.99, "max_false_positive_rate": 0.001},
        "department_reconciliation": {
            "min_recall": 0.99, "max_false_positive_rate": 0.001,
        },
        "gross_margin_band": {"min_recall": 0.95, "max_false_positive_rate": 0.001},
    },
    "unscored_rules": {"max_clean_flags_per_1000": 6.0},
    "blocking_data_sets": ["training", "holdout"],
}
DATA_SETS: tuple[str, ...] = ("training", "holdout", "time_holdout")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="evaluate_detection",
        description=(
            "Score the department rules against the sim engine's "
            "anomaly_log.csv and count the store-day value rules' flags "
            "as unlabelled outliers."
        ),
    )
    p.add_argument("--flags-path", type=Path, required=True,
                   help="Path to anomaly_flags.parquet produced by detect_cli.")
    p.add_argument("--anomaly-log-path", type=Path, required=True,
                   help="Path to the sim engine's anomaly_log.csv.")
    p.add_argument("--metrics-path", type=Path, required=True,
                   help="Path to store_daily_metrics.parquet (for FPR universe).")
    p.add_argument("--output-path", type=Path,
                   help="Optional path to write the JSON report to.")
    p.add_argument("--training-seed", type=int,
                   help="Seed the training sim tree was generated with (recorded "
                        "in scope; required with a holdout).")
    holdout = p.add_argument_group(
        "holdout",
        "A second sim dataset, generated with another seed over the same window "
        "and run through detection with the same rules config. All four "
        "options go together.",
    )
    holdout.add_argument("--holdout-flags-path", type=Path)
    holdout.add_argument("--holdout-metrics-path", type=Path)
    holdout.add_argument("--holdout-anomaly-log-path", type=Path)
    holdout.add_argument("--holdout-seed", type=int)
    time_holdout = p.add_argument_group(
        "time-based holdout",
        "Detection output for a tree generated with the training seed that runs "
        "past the last fitted date, with the same rules config. Only the "
        "store-days from --time-holdout-start to --time-holdout-end are scored. "
        "All six options go together, and need --training-seed.",
    )
    time_holdout.add_argument("--time-holdout-flags-path", type=Path)
    time_holdout.add_argument("--time-holdout-metrics-path", type=Path)
    time_holdout.add_argument("--time-holdout-anomaly-log-path", type=Path)
    time_holdout.add_argument("--time-holdout-start", type=date.fromisoformat)
    time_holdout.add_argument("--time-holdout-end", type=date.fromisoformat)
    time_holdout.add_argument("--fitted-through", type=date.fromisoformat,
                              help="Last date any threshold was fitted on.")
    return p


def _holdout_requested(args: argparse.Namespace) -> bool:
    """True when the holdout options are complete; exit 2 when partial."""
    given = {
        "--holdout-flags-path": args.holdout_flags_path,
        "--holdout-metrics-path": args.holdout_metrics_path,
        "--holdout-anomaly-log-path": args.holdout_anomaly_log_path,
        "--holdout-seed": args.holdout_seed,
    }
    missing = [name for name, value in given.items() if value is None]
    if len(missing) == len(given):
        return False
    if missing:
        build_parser().error("holdout options go together; missing " + ", ".join(missing))
    if args.training_seed is None:
        build_parser().error("--training-seed is required with a holdout")
    return True


def _time_holdout_requested(args: argparse.Namespace) -> bool:
    """True when the time-holdout options are complete; exit 2 when partial."""
    given = {
        "--time-holdout-flags-path": args.time_holdout_flags_path,
        "--time-holdout-metrics-path": args.time_holdout_metrics_path,
        "--time-holdout-anomaly-log-path": args.time_holdout_anomaly_log_path,
        "--time-holdout-start": args.time_holdout_start,
        "--time-holdout-end": args.time_holdout_end,
        "--fitted-through": args.fitted_through,
    }
    missing = [name for name, value in given.items() if value is None]
    if len(missing) == len(given):
        return False
    if missing:
        build_parser().error(
            "time-holdout options go together; missing " + ", ".join(missing)
        )
    if args.training_seed is None:
        build_parser().error("--training-seed is required with a time-based holdout")
    return True


def load_inputs(
    flags_path: Path, metrics_path: Path, anomaly_log_path: Path,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    flags = pd.read_parquet(flags_path)
    metrics = pd.read_parquet(metrics_path)
    log = pd.read_csv(anomaly_log_path)
    if "date_key" in log.columns:
        log["date"] = pd.to_datetime(log["date_key"]).dt.date
    elif "date" in log.columns:
        log["date"] = pd.to_datetime(log["date"]).dt.date
    else:
        raise ValueError("anomaly_log.csv must have date_key or date column")
    if "store_id" not in log.columns:
        raise ValueError("anomaly_log.csv must have store_id column")
    log["store_id"] = log["store_id"].astype("Int64")
    return flags, metrics, log


def _store_day_set(df: pd.DataFrame) -> set[tuple[Any, int]]:
    return {(d, int(s)) for d, s in zip(df["date"], df["store_id"])}


def compute_metrics(
    flags: pd.DataFrame, metrics: pd.DataFrame, log: pd.DataFrame,
) -> dict:
    metric_cells = _store_day_set(metrics)

    log_rows = log.dropna(subset=["store_id"]).copy()
    log_rows["store_id"] = log_rows["store_id"].astype(int)
    if "anomaly_type" not in log_rows.columns:
        log_rows["anomaly_type"] = "unknown"
    pairs_by_type: dict[str, set] = {
        str(t): _store_day_set(g) for t, g in log_rows.groupby("anomaly_type")
    }
    injected = set().union(*pairs_by_type.values()) if pairs_by_type else set()
    clean = metric_cells - injected

    flagged_by_rule = {
        str(r): _store_day_set(g) for r, g in flags.groupby("rule_id", sort=True)
    }
    scored_flagged = set().union(
        *(flagged_by_rule.get(r, set()) for r in SCORED_RULES)
    )
    unscored_flagged = set().union(
        *(flagged_by_rule.get(r, set()) for r in UNSCORED_RULES)
    )

    matched = injected & scored_flagged
    # A type counts as matched only where a scored rule that targets it
    # fired; a hit from another scored rule is not evidence for the type.
    flagged_by_target_type: dict[str, set] = {}
    for rule_id, targets in SCORED_RULES.items():
        for t in targets:
            flagged_by_target_type.setdefault(t, set()).update(
                flagged_by_rule.get(rule_id, set())
            )
    by_type = {}
    for t, p in sorted(pairs_by_type.items()):
        hits = p & flagged_by_target_type.get(t, set())
        by_type[t] = {
            "injected": len(p),
            "matched": len(hits),
            "recall": len(hits) / len(p) if p else 0.0,
        }
    fps = clean & scored_flagged

    scored = {}
    for rule_id, targets in SCORED_RULES.items():
        flagged = flagged_by_rule.get(rule_id, set())
        target_pairs = set().union(*(pairs_by_type.get(t, set()) for t in targets))
        tp = flagged & target_pairs
        scored[rule_id] = {
            "target_anomaly_types": list(targets),
            "target_store_days": len(target_pairs),
            "flagged_store_days": len(flagged),
            "true_positives": len(tp),
            "recall": len(tp) / len(target_pairs) if target_pairs else 0.0,
            "false_positives": len(flagged & clean),
            "other_injected_store_days": len((flagged & injected) - target_pairs),
        }

    unscored = {}
    for rule_id in UNSCORED_RULES:
        flagged = flagged_by_rule.get(rule_id, set())
        unscored[rule_id] = {
            "flagged_store_days": len(flagged),
            "on_clean_store_days": len(flagged & clean),
            "on_injected_store_days": len(flagged & injected),
        }

    return {
        "global": {
            "injected_pairs": len(injected),
            "matched_pairs": len(matched),
            "recall": len(matched) / len(injected) if injected else 0.0,
        },
        "by_anomaly_type": by_type,
        "false_positive_rate": len(fps) / len(clean) if clean else 0.0,
        "false_positives": len(fps),
        "negative_universe": len(clean),
        "flag_rate": len(flags) / len(metrics) if len(metrics) else 0.0,
        "total_flags": len(flags),
        "total_metric_rows": len(metrics),
        "scored_rules": scored,
        "unscored_rules": unscored,
        "unlabelled_outlier_store_days": len((clean & unscored_flagged) - scored_flagged),
        "scope": {
            "matching": "store_day",
            "window": _window(metrics),
            "training_seed": None,
            "injected_anomaly_types": sorted(pairs_by_type),
            "scored_rule_ids": list(SCORED_RULES),
            "unscored_rule_ids": list(UNSCORED_RULES),
            "global_and_false_positive_rate_cover": "scored_rules",
            "thresholds_derived_from_this_data": True,
            "limits": LIMITS,
        },
    }


def _window(metrics: pd.DataFrame) -> dict[str, str | None]:
    if metrics.empty:
        return {"start": None, "end": None}
    dates = pd.to_datetime(metrics["date"])
    return {
        "start": dates.min().date().isoformat(),
        "end": dates.max().date().isoformat(),
    }


def compute_holdout(
    flags: pd.DataFrame, metrics: pd.DataFrame, log: pd.DataFrame, *, seed: int,
) -> dict:
    """Score a holdout dataset against its own anomaly log.

    The flags must come from the same rules config as the training run:
    nothing is refitted. The block repeats the training report's figures
    under the same key names, plus the seed and the window.
    """
    full = compute_metrics(flags, metrics, log)
    block: dict[str, Any] = {
        "seed": seed,
        "window": full["scope"]["window"],
        "thresholds_refit": False,
    }
    block.update({key: full[key] for key in HOLDOUT_KEYS})
    return block


def attach_holdout(report: dict, holdout: dict, *, training_seed: int) -> dict:
    """Add the holdout block to a training report and rescope its caveat.

    The training figures keep their keys and values. Raises ValueError when
    the holdout covers a different window, because the two would then not be
    comparable.
    """
    if holdout["window"] != report["scope"]["window"]:
        raise ValueError(
            f"holdout window {holdout['window']} differs from the training "
            f"window {report['scope']['window']}"
        )
    report["holdout"] = holdout
    report["scope"]["training_seed"] = training_seed
    report["scope"]["limits"] = _limits(report)
    return report


def _in_window(df: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    dates = pd.to_datetime(df["date"]).dt.date
    return df[(dates >= start) & (dates <= end)]


def compute_time_holdout(
    flags: pd.DataFrame, metrics: pd.DataFrame, log: pd.DataFrame, *,
    seed: int, start: date, end: date, fitted_through: date,
) -> dict:
    """Score the store-days from ``start`` to ``end`` of a tree that runs past
    the last fitted date.

    Detection ran over the whole tree, so the look-back rules had their
    history; only the window's flags, store-days and injections are scored.
    Raises ValueError when the window starts on or before ``fitted_through``,
    ends before it starts, or is not covered by the tree's store-days.
    """
    if start <= fitted_through:
        raise ValueError(
            f"time-based holdout starts {start}, on or before the fitted-through "
            f"date {fitted_through}"
        )
    if end < start:
        raise ValueError(f"time-based holdout ends {end}, before it starts {start}")
    window_metrics = _in_window(metrics, start, end)
    window = _window(window_metrics)
    if window != {"start": start.isoformat(), "end": end.isoformat()}:
        raise ValueError(
            f"the time-based holdout tree's store-days cover {window}, not "
            f"{start} to {end}"
        )
    full = compute_metrics(
        _in_window(flags, start, end), window_metrics, _in_window(log, start, end),
    )
    block: dict[str, Any] = {
        "seed": seed,
        "window": window,
        "fitted_through": fitted_through.isoformat(),
        "thresholds_refit": False,
    }
    block.update({key: full[key] for key in HOLDOUT_KEYS})
    return block


def attach_time_holdout(report: dict, block: dict, *, training_seed: int) -> dict:
    """Add the time-based holdout block and rescope the caveat.

    Raises ValueError when the block was not generated with the training seed
    or starts on or before the training window's last date.
    """
    if block["seed"] != training_seed:
        raise ValueError(
            f"time-based holdout seed {block['seed']} is not the training seed "
            f"{training_seed}"
        )
    training_end = report["scope"]["window"]["end"]
    if training_end is not None and block["window"]["start"] <= training_end:
        raise ValueError(
            f"time-based holdout starts {block['window']['start']}, inside the "
            f"training window ending {training_end}"
        )
    report["time_holdout"] = block
    report["scope"]["training_seed"] = training_seed
    report["scope"]["limits"] = _limits(report)
    return report


def _limits(report: dict) -> str:
    text = LIMITS_WITH_HOLDOUT if "holdout" in report else LIMITS
    if "time_holdout" in report:
        text += " " + LIMITS_TIME_HOLDOUT.format(
            fitted_through=report["time_holdout"]["fitted_through"]
        )
    return text


def _check(value: float | None, *, at_least: float | None = None,
           at_most: float | None = None) -> dict[str, Any]:
    if at_least is not None:
        passes = value is None or value >= at_least
        return {"value": value, "at_least": at_least, "passes": passes}
    passes = value is None or value <= float(at_most)  # type: ignore[arg-type]
    return {"value": value, "at_most": at_most, "passes": passes}


def rule_checks(figures: dict) -> dict[str, dict[str, dict[str, Any]]]:
    """Every rule's floor checks on one data set's figures."""
    clean = figures["negative_universe"]
    checks: dict[str, dict[str, dict[str, Any]]] = {}
    for rule_id, floor in FLOORS["scored_rules"].items():
        st = figures["scored_rules"][rule_id]
        recall = st["recall"] if st["target_store_days"] else None
        fpr = st["false_positives"] / clean if clean else 0.0
        checks[rule_id] = {
            "recall": _check(recall, at_least=floor["min_recall"]),
            "false_positive_rate": _check(
                fpr, at_most=floor["max_false_positive_rate"],
            ),
        }
    ceiling = FLOORS["unscored_rules"]["max_clean_flags_per_1000"]
    for rule_id in UNSCORED_RULES:
        on_clean = figures["unscored_rules"][rule_id]["on_clean_store_days"]
        per_1000 = on_clean / clean * 1000 if clean else 0.0
        checks[rule_id] = {"clean_flags_per_1000": _check(per_1000, at_most=ceiling)}
    return checks


def _data_sets(report: dict) -> dict[str, dict]:
    present = {"training": report}
    for name in DATA_SETS[1:]:
        if name in report:
            present[name] = report[name]
    return present


def compute_floor_checks(report: dict) -> dict[str, Any]:
    """The floor checks for every data set the report holds now."""
    checks: dict[str, Any] = {}
    for name, figures in _data_sets(report).items():
        rules = rule_checks(figures)
        checks[name] = {
            "blocks_build": name in FLOORS["blocking_data_sets"],
            "passes": all(c["passes"] for rule in rules.values() for c in rule.values()),
            "rules": rules,
        }
    return checks


def attach_floor_checks(report: dict) -> dict:
    """Add ``floors`` and ``floor_checks``. Call it after every holdout is
    attached, so the checks cover each data set."""
    report["floors"] = json.loads(json.dumps(FLOORS))
    report["floor_checks"] = compute_floor_checks(report)
    return report


def floor_holds(report: dict) -> bool:
    """Every floor holds on each data set that blocks the build."""
    return all(
        block["passes"] for block in compute_floor_checks(report).values()
        if block["blocks_build"]
    )


def _failing(block: dict) -> list[str]:
    return [
        f"{rule_id} {name} {c['value']:.4g}"
        + (f" < {c['at_least']}" if "at_least" in c else f" > {c['at_most']}")
        for rule_id, rule in block["rules"].items()
        for name, c in rule.items() if not c["passes"]
    ]


def render_report(report: dict) -> str:
    g = report["global"]
    types = ", ".join(report["scope"]["injected_anomaly_types"]) or "none"
    lines = ["=" * 72, "Detection scored against the sim's injection log",
             f"Injected anomaly types: {types}", report["scope"]["limits"],
             "=" * 72, "",
             "Rules scored against injected anomalies:",
             f"  {'rule':<28}{'targets':>8}{'TP':>6}{'recall':>8}{'FP':>6}{'other':>7}"]
    for rule_id, st in report["scored_rules"].items():
        lines.append(
            f"  {rule_id:<28}{st['target_store_days']:>8}{st['true_positives']:>6}"
            f"{st['recall']:>8.3f}{st['false_positives']:>6}"
            f"{st['other_injected_store_days']:>7}"
        )
    lines.append(
        f"  Scored rules together: recall {g['recall']:.3f} "
        f"({g['matched_pairs']} / {g['injected_pairs']} injected store-days), "
        f"false-positive rate {report['false_positive_rate']:.4f} "
        f"({report['false_positives']} / {report['negative_universe']} clean store-days)"
    )
    for atype, st in report["by_anomaly_type"].items():
        lines.append(f"    {atype:<24} {st['matched']} / {st['injected']}")
    lines += ["", "Rules with nothing to score against (unlabelled natural outliers):",
              f"  {'rule':<28}{'flagged':>8}{'clean':>7}{'injected':>10}"]
    for rule_id, st in report["unscored_rules"].items():
        lines.append(
            f"  {rule_id:<28}{st['flagged_store_days']:>8}"
            f"{st['on_clean_store_days']:>7}{st['on_injected_store_days']:>10}"
        )
    lines.append(
        f"  Clean store-days flagged only by these rules: "
        f"{report['unlabelled_outlier_store_days']}"
    )
    if "holdout" in report:
        lines += _render_holdout(report["holdout"], "Holdout, seed {seed}")
    if "time_holdout" in report:
        lines += _render_holdout(
            report["time_holdout"],
            "Time-based holdout, seed {seed}, after the last fitted date "
            + report["time_holdout"]["fitted_through"],
        )
    lines += _render_floor_checks(report)
    lines.append("=" * 72)
    return "\n".join(lines)


def _render_floor_checks(report: dict) -> list[str]:
    lines = ["", "-" * 72, "Per-rule floors:"]
    for rule_id, floor in FLOORS["scored_rules"].items():
        lines.append(
            f"  {rule_id:<28}recall >= {floor['min_recall']}, "
            f"false-positive rate <= {floor['max_false_positive_rate']}"
        )
    lines.append(
        f"  {'each unscored rule':<28}clean-day flags per 1,000 clean store-days <= "
        f"{FLOORS['unscored_rules']['max_clean_flags_per_1000']}"
    )
    for name, block in compute_floor_checks(report).items():
        role = "blocks the build" if block["blocks_build"] else "shown only"
        status = "holds" if block["passes"] else "BROKEN"
        lines.append(f"Floors on {name.replace('_', ' ')} ({role}): {status}")
        lines += [f"    {item}" for item in _failing(block)]
    return lines


def _render_holdout(h: dict, title: str) -> list[str]:
    g = h["global"]
    window = h["window"]
    lines = ["", "-" * 72,
             f"{title.format(seed=h['seed'])}, {window['start']} to {window['end']} "
             "(same rules config, thresholds not refitted):",
             f"  {'rule':<28}{'targets':>8}{'TP':>6}{'recall':>8}{'FP':>6}"]
    for rule_id, st in h["scored_rules"].items():
        lines.append(
            f"  {rule_id:<28}{st['target_store_days']:>8}{st['true_positives']:>6}"
            f"{st['recall']:>8.3f}{st['false_positives']:>6}"
        )
    lines.append(
        f"  Scored rules together: recall {g['recall']:.3f} "
        f"({g['matched_pairs']} / {g['injected_pairs']} injected store-days), "
        f"false-positive rate {h['false_positive_rate']:.4f} "
        f"({h['false_positives']} / {h['negative_universe']} clean store-days)"
    )
    lines.append(f"  {'unscored rule':<28}{'flagged':>8}{'clean':>7}{'injected':>10}")
    for rule_id, st in h["unscored_rules"].items():
        lines.append(
            f"  {rule_id:<28}{st['flagged_store_days']:>8}"
            f"{st['on_clean_store_days']:>7}{st['on_injected_store_days']:>10}"
        )
    lines.append(
        f"  Clean store-days flagged only by unscored rules: "
        f"{h['unlabelled_outlier_store_days']}"
    )
    return lines


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    with_holdout = _holdout_requested(args)
    with_time_holdout = _time_holdout_requested(args)

    report = compute_metrics(
        *load_inputs(args.flags_path, args.metrics_path, args.anomaly_log_path)
    )
    report["scope"]["training_seed"] = args.training_seed
    if with_holdout:
        holdout = compute_holdout(
            *load_inputs(args.holdout_flags_path, args.holdout_metrics_path,
                         args.holdout_anomaly_log_path),
            seed=args.holdout_seed,
        )
        try:
            attach_holdout(report, holdout, training_seed=args.training_seed)
        except ValueError as exc:
            print(f"evaluate_detection: {exc}", file=sys.stderr)
            return 2
    if with_time_holdout:
        try:
            block = compute_time_holdout(
                *load_inputs(args.time_holdout_flags_path, args.time_holdout_metrics_path,
                             args.time_holdout_anomaly_log_path),
                seed=args.training_seed,
                start=args.time_holdout_start,
                end=args.time_holdout_end,
                fitted_through=args.fitted_through,
            )
            attach_time_holdout(report, block, training_seed=args.training_seed)
        except ValueError as exc:
            print(f"evaluate_detection: {exc}", file=sys.stderr)
            return 2
    attach_floor_checks(report)

    print(render_report(report))

    if args.output_path:
        args.output_path.parent.mkdir(parents=True, exist_ok=True)
        args.output_path.write_text(json.dumps(report, default=str, indent=2),
                                    encoding="utf-8")

    return 0 if floor_holds(report) else 1


if __name__ == "__main__":
    sys.exit(main())
