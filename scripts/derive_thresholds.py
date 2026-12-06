"""Derive every band threshold in config/detection_rules.yaml from data.

One method for all band rules:

1. Take the store-days the sim did not inject an anomaly into (any row of
   the sim's ``anomaly_log.csv`` marks its store-day as injected). For
   ``yoy_comp`` the store-day a year earlier must be clean too.
2. Compute the statistic the rule tests, at the grain the rule flags
   (one value per store-day), per store profile where the rule is per
   profile.
3. Take the lower and upper tail percentiles (``--tail``, default 0.1% on
   each side, so about 0.2% of clean store-days fall outside each band).
4. Set the rule's parameters to the smallest band of the rule's own shape
   that contains that range, rounding outward.

Statistics per rule:

* ``revenue_band``: total_sales / base_daily_revenue. Bounds free.
* ``labor_pct_band``: labor_cost_pct per profile. Center and half-width free.
* ``avg_ticket_band``: avg_basket_size per profile. Center and band_pct free.
* ``transactions_band``: transaction_count / (base_daily_revenue / profile
  ticket center), using the ticket centers derived above. Bounds free.
* ``yoy_comp``: total_sales / total_sales 364 days earlier. Bounds free.
* ``revenue_zscore_28d``: |z| as the rule computes it; the threshold is the
  (1 - 2 x tail) percentile, the same two-sided tail mass.
* ``gross_margin_band``: two bands, one for department rows with an
  active promotion and one for the rest. For each, per store-day, the
  lowest and the highest margin among that kind of row; the lower bound
  comes from the lows and the upper bound from the highs.

The revenue, transactions and yoy ratio bands are chain-wide: one band
for every store, scaled by its own base revenue. The output also reports
each profile's own ratio band (``ratio_bands_by_profile``), worked out
the same way, so a fit report can show whether per-profile ratio bands
would be tighter; the rules do not read them.

Like ``evaluate_detection.py``, this script reads the sim's anomaly log
and nothing in ``src/`` imports it.

Usage::

    python scripts/derive_thresholds.py \\
        --metrics-dir data/processed/canonical \\
        --sim-output-root /path/to/sim/output

Promotions are read from ``<sim-output-root>/promotions/promotions.csv``
unless ``--promotions-path`` is given. ``--start`` and ``--end`` fit on a
date window only, for a dated threshold revision; the metrics should still
hold the year before ``--start``, which ``yoy_comp`` and the z-score read
as history.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import yaml  # noqa: E402

from src.detect_rules import (  # noqa: E402
    YOY_LAG_DAYS,
    active_promotion_mask,
    trailing_window_stats,
)

DEFAULT_TAIL = 0.001


def _floor(x: float, digits: int) -> float:
    f = 10 ** digits
    return math.floor(x * f + 1e-9) / f


def _ceil(x: float, digits: int) -> float:
    f = 10 ** digits
    return math.ceil(x * f - 1e-9) / f


def _q(series: pd.Series, p: float) -> float:
    return float(np.quantile(series.to_numpy(dtype=float), p))


def _ratio_band(ratios: pd.Series, lo_p: float, hi_p: float) -> dict:
    lo, hi = _q(ratios, lo_p), _q(ratios, hi_p)
    return {
        "ratio_lower": _floor(lo, 3), "ratio_upper": _ceil(hi, 3), "observed": [lo, hi],
        "store_days": int(len(ratios)),
    }


def _in_window(dates: pd.Series, start: date | None, end: date | None) -> pd.Series:
    keep = pd.Series(True, index=dates.index)
    if start is not None:
        keep &= dates >= start
    if end is not None:
        keep &= dates <= end
    return keep


def load_injected_store_days(sim_output_root: Path) -> set[tuple]:
    pairs: set[tuple] = set()
    for path in sorted(Path(sim_output_root).glob("daily/*/*/*/anomaly_log.csv")):
        log = pd.read_csv(path)
        for d, s in zip(log["date_key"], log["store_id"]):
            pairs.add((pd.Timestamp(d).date(), int(s)))
    return pairs


def derive(
    metrics: pd.DataFrame,
    department: pd.DataFrame,
    dim_stores: pd.DataFrame,
    injected: set[tuple],
    rules_config: dict,
    promotions: pd.DataFrame,
    tail: float = DEFAULT_TAIL,
    *,
    start: date | None = None,
    end: date | None = None,
) -> dict:
    """Return the derived parameters per rule, plus the percentiles used.

    ``start`` and ``end`` (inclusive) limit the store-days the statistics
    are taken from. Rows before ``start`` still serve as history: the day
    364 days back for ``yoy_comp`` and the rolling window for the z-score.
    A rule with nothing to fit in the window is reported as not fitted.
    """
    lo_p, hi_p = tail, 1.0 - tail
    m = metrics.merge(
        dim_stores[["store_id", "base_daily_revenue", "trade_area_profile"]],
        on="store_id",
    )
    m["injected"] = [(d, int(s)) in injected for d, s in zip(m["date"], m["store_id"])]
    m["in_window"] = _in_window(m["date"], start, end)
    if not m["in_window"].any():
        raise ValueError("no store rows in the window")
    clean = m[~m["injected"] & m["in_window"]]
    open_clean = clean[clean["total_sales"] > 0]
    window_dates = m.loc[m["in_window"], "date"]
    out: dict = {
        "tail": tail,
        "window": {"start": min(window_dates).isoformat(), "end": max(window_dates).isoformat()},
        "clean_store_days": int(len(clean)),
    }

    # revenue_band
    r = open_clean["total_sales"] / open_clean["base_daily_revenue"]
    lo, hi = _q(r, lo_p), _q(r, hi_p)
    out["revenue_band"] = {
        "ratio_lower": _floor(lo, 3), "ratio_upper": _ceil(hi, 3), "observed": [lo, hi],
    }

    # labor_pct_band and avg_ticket_band, per profile
    labor, ticket = {}, {}
    for profile, grp in sorted(open_clean.groupby("trade_area_profile")):
        x = grp["labor_cost_pct"].dropna()
        lo, hi = _q(x, lo_p), _q(x, hi_p)
        center = round((lo + hi) / 2, 4)
        labor[profile] = {
            "center": center,
            "half_width_pp": _ceil(max(center - lo, hi - center), 4),
            "observed": [lo, hi],
        }
        x = grp["avg_basket_size"].dropna()
        lo, hi = _q(x, lo_p), _q(x, hi_p)
        center = round((lo + hi) / 2, 2)
        ticket[profile] = {
            "center": center,
            "band_pct": _ceil(max(center - lo, hi - center) / center, 3),
            "observed": [lo, hi],
        }
    out["labor_pct_band"] = labor
    out["avg_ticket_band"] = ticket

    # transactions_band, against the derived ticket centers
    centers = open_clean["trade_area_profile"].map(
        {p: v["center"] for p, v in ticket.items()}
    )
    r = open_clean["transaction_count"] / (open_clean["base_daily_revenue"] / centers)
    lo, hi = _q(r, lo_p), _q(r, hi_p)
    out["transactions_band"] = {
        "ratio_lower": _floor(lo, 3), "ratio_upper": _ceil(hi, 3), "observed": [lo, hi],
    }

    by_profile: dict[str, dict] = {"revenue_band": {}, "transactions_band": {}, "yoy_comp": {}}
    revenue_ratio = open_clean["total_sales"] / open_clean["base_daily_revenue"]
    transactions_ratio = r
    for name in sorted(set(open_clean["trade_area_profile"])):
        in_profile = open_clean["trade_area_profile"] == name
        by_profile["revenue_band"][name] = _ratio_band(revenue_ratio[in_profile], lo_p, hi_p)
        by_profile["transactions_band"][name] = _ratio_band(
            transactions_ratio[in_profile], lo_p, hi_p,
        )

    # yoy_comp: both days clean
    sales = {(d, int(s)): v for d, s, v in zip(m["date"], m["store_id"], m["total_sales"])}
    ratios = []
    ratio_profiles: list[str] = []
    for d, s, v, store_profile in zip(
        clean["date"], clean["store_id"], clean["total_sales"], clean["trade_area_profile"],
    ):
        prior_key = (d - timedelta(days=YOY_LAG_DAYS), int(s))
        prior = sales.get(prior_key)
        if prior and prior_key not in injected:
            ratios.append(v / prior)
            ratio_profiles.append(str(store_profile))
    r = pd.Series(ratios, dtype=float)
    pair_profiles = pd.Series(ratio_profiles, dtype=object)
    for name in sorted(set(ratio_profiles)):
        by_profile["yoy_comp"][name] = _ratio_band(r[pair_profiles == name], lo_p, hi_p)
    out["ratio_bands_by_profile"] = by_profile
    if r.empty:
        out["yoy_comp"] = {"fitted": False, "reason": "no clean pairs in the window"}
    else:
        lo, hi = _q(r, lo_p), _q(r, hi_p)
        out["yoy_comp"] = {
            "ratio_lower": _floor(lo, 3), "ratio_upper": _ceil(hi, 3),
            "observed": [lo, hi], "pairs": int(len(r)),
        }

    # revenue_zscore_28d: |z| as the rule computes it, on clean current days
    zcfg = rules_config["rules"]["revenue_zscore_28d"]
    window = int(zcfg.get("window_days", 28))
    min_hist = int(zcfg.get("min_history_days", 14))
    df = m.sort_values(["store_id", "date"], kind="mergesort").reset_index(drop=True)
    store_sales = df["total_sales"].to_numpy(dtype=np.float64)
    mean_values = np.full(len(df), np.nan)
    std_values = np.full(len(df), np.nan)
    for positions in df.groupby("store_id", sort=False).indices.values():
        mean_values[positions], std_values[positions] = trailing_window_stats(
            store_sales[positions], window, min_hist,
        )
    mean = pd.Series(mean_values, index=df.index)
    std = pd.Series(std_values, index=df.index)
    valid = mean.notna() & std.notna() & (std > 0) & ~df["injected"] & df["in_window"]
    z = ((df.loc[valid, "total_sales"] - mean[valid]) / std[valid]).abs()
    if z.empty:
        out["revenue_zscore_28d"] = {"fitted": False, "reason": "no evaluable days in the window"}
    else:
        out["revenue_zscore_28d"] = {
            "zscore_threshold": _ceil(_q(z, 1.0 - 2 * tail), 2), "evaluated": int(len(z)),
        }

    # gross_margin_band: store-day lows and highs, per kind of row
    dept = department[_in_window(department["date"], start, end)].copy()
    dept["injected"] = [
        (d, int(s)) in injected for d, s in zip(dept["date"], dept["store_id"])
    ]
    dept["promoted"] = active_promotion_mask(dept, promotions)
    margin: dict[str, dict[str, object] | None] = {}
    for key, promoted in (("regular", False), ("promotion", True)):
        rows = dept[~dept["injected"] & (dept["promoted"] == promoted)]
        g = rows.groupby(["date", "store_id"])["gross_margin_pct"]
        if g.ngroups == 0:
            margin[key] = None
            continue
        lo, hi = _q(g.min(), lo_p), _q(g.max(), hi_p)
        low, high = _floor(lo, 3), _ceil(hi, 3)
        margin[key] = {
            "center": round((low + high) / 2, 4),
            "half_width": round((high - low) / 2, 4),
            "band": [low, high],
            "observed": [lo, hi],
            "store_days": int(g.ngroups),
        }
    out["gross_margin_band"] = margin
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="derive_thresholds", description=__doc__.split("\n")[0])
    p.add_argument("--metrics-dir", type=Path, required=True,
                   help="Folder with store_daily_metrics, department_daily_metrics "
                        "and dim_stores parquets.")
    p.add_argument("--sim-output-root", type=Path, required=True,
                   help="Sim output tree; its daily anomaly logs mark injected store-days.")
    p.add_argument("--promotions-path", type=Path,
                   help="promotions.csv (default: <sim-output-root>/promotions/promotions.csv).")
    p.add_argument("--rules-path", type=Path, default=REPO_ROOT / "config" / "detection_rules.yaml")
    p.add_argument("--tail", type=float, default=DEFAULT_TAIL,
                   help="Tail mass on each side (default 0.001).")
    p.add_argument("--start", type=date.fromisoformat,
                   help="First date to fit on (YYYY-MM-DD). Earlier rows are history only.")
    p.add_argument("--end", type=date.fromisoformat,
                   help="Last date to fit on (YYYY-MM-DD).")
    args = p.parse_args(argv)

    result = derive(
        pd.read_parquet(args.metrics_dir / "store_daily_metrics.parquet"),
        pd.read_parquet(args.metrics_dir / "department_daily_metrics.parquet"),
        pd.read_parquet(args.metrics_dir / "dim_stores.parquet"),
        load_injected_store_days(args.sim_output_root),
        # Read without validation: only the z-score window settings are
        # used, and the bands being derived may not be in the file yet.
        yaml.safe_load(args.rules_path.read_text(encoding="utf-8")),
        pd.read_csv(args.promotions_path
                    or args.sim_output_root / "promotions" / "promotions.csv"),
        tail=args.tail,
        start=args.start,
        end=args.end,
    )
    print(json.dumps(result, indent=2, default=float))
    return 0


if __name__ == "__main__":
    sys.exit(main())
