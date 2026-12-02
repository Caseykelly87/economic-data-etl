"""Clean-day flag counts and scored-rule recall over a date window.

Runs detection over the metrics (with every earlier row as history),
keeps the flags dated inside the window, and prints:

* flags per rule per month on clean store-days (store-days the sim did not
  inject an anomaly into), the rate a threshold revision is judged by;
* for the scored rules, recall against the anomalies the sim injected in
  the window, and their false positives on clean store-days.

Like ``evaluate_detection.py`` it reads the sim's anomaly logs, and
nothing in ``src/`` imports it. It writes nothing.

Usage::

    python scripts/report_window_flags.py --metrics-dir m42 \\
        --sim-output-root out42 --start 2026-01-01 --end 2026-11-30
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "scripts"))

from evaluate_detection import compute_metrics  # noqa: E402

from src.detect_rules import load_rules_config, run_all_rules  # noqa: E402
from src.sim_ingest import load_promotions  # noqa: E402


def load_anomaly_log(sim_output_root: Path) -> pd.DataFrame:
    frames = [
        pd.read_csv(p) for p in sorted(Path(sim_output_root).glob("daily/*/*/*/anomaly_log.csv"))
    ]
    columns = ["date_key", "store_id", "department_id", "anomaly_type", "description"]
    log = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=columns)
    log["date"] = [date.fromisoformat(str(d)) for d in log["date_key"]]
    return log


def report(
    metrics: pd.DataFrame,
    department: pd.DataFrame,
    dim_stores: pd.DataFrame,
    promotions: pd.DataFrame,
    log: pd.DataFrame,
    rules_config: dict,
    start: date,
    end: date,
) -> dict:
    flags = run_all_rules(
        metrics, dim_stores, rules_config,
        department_metrics_df=department, promotions_df=promotions,
    )
    in_window = (flags["date"] >= start) & (flags["date"] <= end)
    flags = flags[in_window].reset_index(drop=True)
    store_days = metrics[(metrics["date"] >= start) & (metrics["date"] <= end)]
    log = log[(log["date"] >= start) & (log["date"] <= end)]
    injected = {(d, int(s)) for d, s in zip(log["date"], log["store_id"])}
    clean = [(d, int(s)) not in injected for d, s in zip(flags["date"], flags["store_id"])]
    clean_flags = flags[clean]
    months = [f"{d:%Y-%m}" for d in clean_flags["date"]]
    by_month: dict[str, dict[str, int]] = {}
    for month, rule_id in zip(months, clean_flags["rule_id"]):
        by_month.setdefault(month, {}).setdefault(rule_id, 0)
        by_month[month][rule_id] += 1
    scored = compute_metrics(flags, store_days, log)
    pairs = {(d, int(s)) for d, s in zip(store_days["date"], store_days["store_id"])}
    return {
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "clean_store_days": len(pairs - injected),
        "clean_flags_by_month": dict(sorted(by_month.items())),
        "clean_flags_by_rule": {
            r: int(n) for r, n in clean_flags["rule_id"].value_counts().sort_index().items()
        },
        "scored_rules": {
            r: {k: v[k] for k in ("target_store_days", "true_positives", "recall",
                                  "false_positives")}
            for r, v in scored["scored_rules"].items()
        },
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="report_window_flags", description=__doc__.split("\n")[0])
    p.add_argument("--metrics-dir", type=Path, required=True)
    p.add_argument("--sim-output-root", type=Path, required=True)
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument("--rules-path", type=Path, default=REPO_ROOT / "config" / "detection_rules.yaml")
    args = p.parse_args(argv)
    result = report(
        pd.read_parquet(args.metrics_dir / "store_daily_metrics.parquet"),
        pd.read_parquet(args.metrics_dir / "department_daily_metrics.parquet"),
        pd.read_parquet(args.metrics_dir / "dim_stores.parquet"),
        load_promotions(args.sim_output_root / "promotions" / "promotions.csv"),
        load_anomaly_log(args.sim_output_root),
        load_rules_config(args.rules_path),
        args.start, args.end,
    )
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
