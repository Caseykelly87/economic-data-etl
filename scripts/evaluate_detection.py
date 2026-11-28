"""Score anomaly flags against the sim engine's injection log.

This script is not part of the ETL package and is the only code in the
repository that reads ``anomaly_log.csv``. Nothing under ``src/``
imports it, so detection runs on operational data alone.

What it measures, and what it does not
--------------------------------------
* The sim injects four anomaly types, all structural or margin
  problems at department grain: ``integrity_breach``,
  ``missing_department``, ``margin_outlier`` and ``duplicate_row``.
  Each has a department rule written for it. The sim injects no
  store-day value anomalies (revenue, traffic, ticket or labor
  swings). A store-day value rule can only score a true positive by
  landing on an injected store-day, in practice a missing department,
  which lowers the store's sales total. Its other flags count as false
  positives.
* Thresholds were set by people who knew the injected sizes (the
  smallest integrity breach, the injected margins). The figures are a
  regression check on this sim, not an accuracy estimate for real data.
* Matching is per store-day: an injected store-day counts as matched
  when any rule flags it, whether or not it is the rule written for
  that anomaly type. ``by_rule`` reports each rule separately so the
  difference is visible.

Report keys
-----------
* ``global``: injected store-days, how many were flagged, recall.
* ``by_anomaly_type``: the same per injected type.
* ``false_positive_rate``: of store-days with no injected anomaly, the
  share that received any flag (``false_positives`` over
  ``negative_universe``).
* ``by_rule``: per rule, store-days flagged, true positives (flagged and
  injected), false positives (flagged and not injected), precision, and
  true positives per anomaly type.
* ``scope``: the anomaly types present in the log and the rules whose
  flags were all false positives.
* ``flag_rate``: flag rows over metric rows (advisory).

Exit code: 0 when the regression floor holds (global recall >= 0.35
and false-positive rate <= 0.10), 1 otherwise. The JSON is written in
both cases.

How to run::

    python scripts/evaluate_detection.py \\
        --flags-path data/processed/canonical/anomaly_flags.parquet \\
        --anomaly-log-path /path/to/anomaly_log.csv \\
        --metrics-path data/processed/canonical/store_daily_metrics.parquet
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd

# Regression floor. Far below what the rules reach on the sim's
# structural anomalies; it exists to catch a broken rule, not to grade
# detection quality.
CONTRACT_GLOBAL_RECALL = 0.35
CONTRACT_FPR = 0.10


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="evaluate_detection",
        description=(
            "Score anomaly flags against the sim engine's anomaly_log.csv: "
            "recall per injected type, false-positive rate, and true and "
            "false positives per rule."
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
    return p


def load_inputs(args: argparse.Namespace) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    flags = pd.read_parquet(args.flags_path)
    metrics = pd.read_parquet(args.metrics_path)
    log = pd.read_csv(args.anomaly_log_path)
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
    flagged = _store_day_set(flags)
    metric_cells = _store_day_set(metrics)

    log_rows = log.dropna(subset=["store_id"]).copy()
    log_rows["store_id"] = log_rows["store_id"].astype(int)

    injected_pairs = {(d, sid) for d, sid in zip(log_rows["date"], log_rows["store_id"])}

    matched_pairs = injected_pairs & flagged
    global_recall = len(matched_pairs) / len(injected_pairs) if injected_pairs else 0.0

    by_type: dict[str, dict] = {}
    if "anomaly_type" in log_rows.columns:
        for atype, grp in log_rows.groupby("anomaly_type"):
            type_pairs = {(d, sid) for d, sid in zip(grp["date"], grp["store_id"])}
            type_matched = type_pairs & flagged
            by_type[str(atype)] = {
                "injected": len(type_pairs),
                "matched": len(type_matched),
                "recall": len(type_matched) / len(type_pairs) if type_pairs else 0.0,
            }

    negative_universe = metric_cells - injected_pairs
    fps = negative_universe & flagged
    fpr = len(fps) / len(negative_universe) if negative_universe else 0.0

    flag_rate = len(flags) / len(metrics) if len(metrics) else 0.0

    pair_types: dict[tuple[Any, int], set[str]] = {}
    if "anomaly_type" in log_rows.columns:
        for d, sid, atype in zip(
            log_rows["date"], log_rows["store_id"], log_rows["anomaly_type"]
        ):
            pair_types.setdefault((d, sid), set()).add(str(atype))

    by_rule: dict[str, dict] = {}
    for rule_id, grp in flags.groupby("rule_id", sort=True):
        rule_pairs = _store_day_set(grp)
        tp_pairs = rule_pairs & injected_pairs
        tp_by_type: dict[str, int] = {}
        for pair in tp_pairs:
            for atype in pair_types.get(pair, ()):
                tp_by_type[atype] = tp_by_type.get(atype, 0) + 1
        by_rule[str(rule_id)] = {
            "flagged_store_days": len(rule_pairs),
            "true_positives": len(tp_pairs),
            "false_positives": len(rule_pairs - injected_pairs),
            "precision": len(tp_pairs) / len(rule_pairs) if rule_pairs else 0.0,
            "true_positives_by_anomaly_type": dict(sorted(tp_by_type.items())),
        }

    return {
        "global": {
            "injected_pairs": len(injected_pairs),
            "matched_pairs": len(matched_pairs),
            "recall": global_recall,
        },
        "by_anomaly_type": by_type,
        "false_positive_rate": fpr,
        "false_positives": len(fps),
        "negative_universe": len(negative_universe),
        "flag_rate": flag_rate,
        "total_flags": len(flags),
        "total_metric_rows": len(metrics),
        "by_rule": by_rule,
        "scope": {
            "matching": "store_day",
            "injected_anomaly_types": sorted(by_type),
            "rules_with_only_false_positives": sorted(
                r for r, stats in by_rule.items() if stats["true_positives"] == 0
            ),
        },
    }


def floor_holds(report: dict) -> bool:
    return (
        report["global"]["recall"] >= CONTRACT_GLOBAL_RECALL
        and report["false_positive_rate"] <= CONTRACT_FPR
    )


def render_report(report: dict) -> str:
    lines: list[str] = []
    g = report["global"]
    types = ", ".join(report["scope"]["injected_anomaly_types"]) or "none"
    lines.append("=" * 72)
    lines.append("Detection scored against the sim's injection log")
    lines.append(f"Injected anomaly types measured: {types}")
    lines.append("No store-day value anomalies are injected; a value rule scores a")
    lines.append("true positive only when it lands on an injected store-day.")
    lines.append("=" * 72)
    lines.append(
        f"Recall, any rule:  {g['recall']:.3f}  "
        f"({g['matched_pairs']} / {g['injected_pairs']} injected store-days)"
    )
    lines.append(
        f"False-positive rate: {report['false_positive_rate']:.4f}  "
        f"({report['false_positives']} / {report['negative_universe']} "
        "non-injected store-days)"
    )
    lines.append(
        f"Flag rate:         {report['flag_rate']:.3f}  "
        f"({report['total_flags']} flags / {report['total_metric_rows']} metric rows)"
    )
    if report["by_anomaly_type"]:
        lines.append("")
        lines.append("Recall per injected type:")
        for atype, stats in sorted(report["by_anomaly_type"].items()):
            lines.append(
                f"  {atype:<24} {stats['recall']:.3f}  "
                f"({stats['matched']} / {stats['injected']})"
            )
    if report["by_rule"]:
        lines.append("")
        lines.append(f"  {'rule':<28}{'flagged':>8}{'TP':>6}{'FP':>6}{'precision':>11}")
        for rule_id, stats in report["by_rule"].items():
            lines.append(
                f"  {rule_id:<28}{stats['flagged_store_days']:>8}"
                f"{stats['true_positives']:>6}{stats['false_positives']:>6}"
                f"{stats['precision']:>11.3f}"
            )
    only_fp = report["scope"]["rules_with_only_false_positives"]
    if only_fp:
        lines.append("")
        lines.append("Rules whose flags were all false positives: " + ", ".join(only_fp))
    lines.append("")
    status = "holds" if floor_holds(report) else "BROKEN"
    lines.append(
        f"Regression floor (recall >= {CONTRACT_GLOBAL_RECALL}, "
        f"false-positive rate <= {CONTRACT_FPR}): {status}"
    )
    lines.append("=" * 72)
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    flags, metrics, log = load_inputs(args)
    report = compute_metrics(flags, metrics, log)

    print(render_report(report))

    if args.output_path:
        args.output_path.parent.mkdir(parents=True, exist_ok=True)
        args.output_path.write_text(json.dumps(report, default=str, indent=2),
                                    encoding="utf-8")

    return 0 if floor_holds(report) else 1


if __name__ == "__main__":
    sys.exit(main())
