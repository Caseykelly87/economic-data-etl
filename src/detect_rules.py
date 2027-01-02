"""Pure-pandas exception detection rules for store-day metrics.

This module owns the detection logic: it consumes a normalized
``store_daily_metrics`` DataFrame plus a ``dim_stores`` DataFrame and
returns an ``anomaly_flags`` DataFrame. It performs no IO outside of
:func:`load_rules_config`, which reads the YAML config; everything else
is pandas + numpy + the schema/exception contracts.

Five statistical-band rules evaluate at store-day grain against the
``store_daily_metrics`` frame:

* ``revenue_band``: total_sales / ``base_daily_revenue`` outside
  ``[ratio_lower, ratio_upper]``
* ``labor_pct_band``: labor_cost_pct vs profile center ± ``half_width_pp``
* ``avg_ticket_band``: avg_basket_size vs profile center ± ``band_pct``
* ``transactions_band``: transaction_count / (``base_daily_revenue /
  avg_ticket_center``) outside ``[ratio_lower, ratio_upper]``
* ``yoy_comp``: current sales over sales on the same weekday a year
  earlier (T-364) outside ``[ratio_lower, ratio_upper]``

One rolling-baseline rule evaluates at store-day grain against the
``store_daily_metrics`` frame, comparing each day's ``total_sales``
against a learned per-store baseline instead of a configured band:

* ``revenue_zscore_28d``: z-score of ``total_sales`` against the mean
  and standard deviation of the store's previous 28 rows, each window's
  statistics computed from that window alone

Three rules evaluate per store-day against the department-grain
``department_daily_metrics`` frame, when that frame is supplied. Margin
and the cross-grain sales total live only at department grain, so these
rules bridge to store-day grain by grouping the department frame on
``(date, store_id)`` rather than reading the store-day band frame:

* ``department_coverage``: department row count not equal to
  ``expected_row_count``, or a ``department_id`` repeated within a
  store-day
* ``gross_margin_band``: any department's ``gross_margin_pct`` outside
  its band (the promotion band when the department has an active
  promotion that day, the regular band otherwise); one flag per
  store-day carrying the single most extreme department
* ``department_reconciliation``: the sum of a store-day's department
  ``net_sales`` differs from the store-grain ``total_sales`` by more
  than ``tolerance`` dollars

Severity bucketing for the band rules: ``info`` if score ≤ ``info_max``,
``warning`` if score ≤ ``warning_max``, else ``critical``. Score is the
distance past the nearer band edge expressed in band-half-widths. The
``gross_margin_band`` rule reuses this ladder. The
``revenue_zscore_28d`` rule uses its own bucketing on ``|z|`` itself
(``info`` from ``zscore_threshold``, 2.43 in the shipped config, up to
3; ``warning`` 3 to 4; ``critical`` ≥ 4). The
``department_coverage`` and ``department_reconciliation`` structural
rules do not produce a graded score; each emits the fixed severity
declared in its config.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable, Iterator, cast

import numpy as np
import pandas as pd
import yaml

from src.exceptions import DetectionConfigError, DetectionInputError
from src.schemas import (
    ANOMALY_FLAG_COLUMNS,
    RULE_IDS,
)

# The rules that read the department-grain frame. Without that frame
# they cannot run; detect_cli requires the frame or an explicit opt-out.
DEPARTMENT_RULE_IDS: tuple[str, ...] = (
    "department_coverage",
    "gross_margin_band",
    "department_reconciliation",
)

# Year-over-year comparisons use the same weekday last year. 364 days is
# exactly 52 weeks; 365 would compare a Saturday with a Friday, and the
# sim's day-of-week factors make that swing larger than most real
# anomalies.
YOY_LAG_DAYS = 364

# Store history detection needs before the first date it judges: the row
# yoy_comp compares with (YOY_LAG_DAYS back). The z-score's 28 prior rows
# lie inside it. Every statistic is computed from its own window, so
# history older than this cannot change a flag.
HISTORY_DAYS = YOY_LAG_DAYS

# ==============================================================================
# Config loader
# ==============================================================================

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"
# The chain config/detection_rules.yaml was fitted on.
REFERENCE_CHAIN_ID = "reference-8"
DEFAULT_RULES_PATH = CONFIG_DIR / "detection_rules.yaml"


def rules_path_for_chain(chain_id: str | None, config_dir: Path = CONFIG_DIR) -> Path:
    """The rules config for a chain: its own file,
    ``config/chains/<chain_id>/detection_rules.yaml``, when it has one,
    otherwise ``config/detection_rules.yaml`` (fitted on the reference
    chain). Thresholds are fitted on a chain's own clean store-days, so a
    chain with a fit of its own is judged by it.
    """
    if chain_id is not None:
        own = Path(config_dir) / "chains" / chain_id / "detection_rules.yaml"
        if own.is_file():
            return own
    return Path(config_dir) / "detection_rules.yaml"



def load_rules_config(path: Path) -> dict:
    """Load and structurally validate a detection rules file.

    The rules file declares the trade area profiles it has bands for;
    there is no separate list of allowed profiles, so a chain with a
    profile of its own needs only its own rules file. Whether every store
    has a band is checked when detection runs, against the stores it is
    given (:func:`run_all_rules`).

    Raises
    ------
    DetectionConfigError
        When a required top-level section is missing, when any rule
        referenced in :data:`RULE_IDS` is absent, when ``bands_by_profile``
        is not a mapping of profile names, or when a required key inside
        any rule block is missing.
    """
    with Path(path).open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    if not isinstance(cfg, dict):
        raise DetectionConfigError("rules config must be a mapping", path=str(path))

    for section in ("rules", "severity"):
        if section not in cfg:
            raise DetectionConfigError(
                "rules config missing required section",
                path=str(path),
                missing_section=section,
            )

    rules = cfg["rules"]
    for rule_id in RULE_IDS:
        if rule_id not in rules:
            raise DetectionConfigError(
                "rules config missing required rule",
                path=str(path),
                missing_rule=rule_id,
            )

    for rule_id in ("labor_pct_band", "avg_ticket_band"):
        _validate_profile_keys(rules.get(rule_id, {}), path, rule_id)
    _validate_required_keys(rules, path)
    _validate_revisions(cfg, path)

    return cfg


# ==============================================================================
# Dated threshold revisions
# ==============================================================================

# Rules whose thresholds a revision may change. Each judges a row on its
# own values, so the rows of each period can be evaluated apart.
# yoy_comp and revenue_zscore_28d read earlier rows, and the structural
# rules have nothing fitted, so they keep one setting throughout.
REVISABLE_RULE_IDS: tuple[str, ...] = (
    "revenue_band",
    "labor_pct_band",
    "avg_ticket_band",
    "transactions_band",
    "gross_margin_band",
)


@dataclass(frozen=True)
class RulePeriod:
    """The rule settings in force from ``start`` through ``end`` (inclusive;
    ``None`` is open-ended)."""

    start: date | None
    end: date | None
    rules: dict


def rule_periods(rules_config: dict) -> list[RulePeriod]:
    """Split the config's ``revisions`` into consecutive periods.

    The first period runs until the day before the first revision and uses
    the ``rules`` block as written. Each revision starts a new period: its
    rule blocks are laid over the previous period's, key by key at the top
    of each rule block (``regular``, ``bands_by_profile``, ...), and keys it
    does not name are kept. With no revisions there is one open period.
    """
    revisions = rules_config.get("revisions") or []
    periods: list[RulePeriod] = []
    current = copy.deepcopy(rules_config["rules"])
    start: date | None = None
    for revision in revisions:
        effective = _as_date(revision.get("effective_from"))
        if effective is None:
            raise DetectionConfigError("revision effective_from is not a date")
        periods.append(RulePeriod(start, effective - timedelta(days=1), current))
        current = copy.deepcopy(current)
        for rule_id, block in (revision.get("rules") or {}).items():
            current[rule_id] = {**current.get(rule_id, {}), **(block or {})}
        start = effective
    periods.append(RulePeriod(start, None, current))
    return periods


def _as_date(value: object) -> date | None:
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            return None
    return None


def _validate_revisions(cfg: dict, path: Path) -> None:
    revisions = cfg.get("revisions")
    if revisions is None:
        return
    if not isinstance(revisions, list):
        raise DetectionConfigError("revisions must be a list", path=str(path))
    previous: date | None = None
    for i, revision in enumerate(revisions):
        if not isinstance(revision, dict):
            raise DetectionConfigError("revision must be a mapping", path=str(path), index=i)
        effective = _as_date(revision.get("effective_from"))
        if effective is None:
            raise DetectionConfigError(
                "revision effective_from must be a YYYY-MM-DD date",
                path=str(path), index=i,
            )
        if previous is not None and effective <= previous:
            raise DetectionConfigError(
                "revision dates must be increasing", path=str(path), index=i,
            )
        previous = effective
        blocks = revision.get("rules") or {}
        if not isinstance(blocks, dict):
            raise DetectionConfigError("revision rules must be a mapping", path=str(path))
        bad = sorted(set(blocks) - set(REVISABLE_RULE_IDS))
        if bad:
            raise DetectionConfigError(
                "rule cannot be revised", path=str(path), index=i, rule_ids=bad,
                revisable=list(REVISABLE_RULE_IDS),
            )
    base_rules = cfg["rules"]
    for period in rule_periods(cfg)[1:]:
        _validate_required_keys(period.rules, path)
        for rule_id in ("labor_pct_band", "avg_ticket_band"):
            _validate_profile_keys(period.rules.get(rule_id, {}), path, rule_id)
            base_profiles = set((base_rules.get(rule_id) or {}).get("bands_by_profile") or {})
            revised = set((period.rules.get(rule_id) or {}).get("bands_by_profile") or {})
            missing = sorted(base_profiles - revised)
            if missing:
                raise DetectionConfigError(
                    "revised rule has no band for a profile",
                    path=str(path), rule_id=rule_id, effective_from=str(period.start),
                    profiles=missing,
                )


# Threshold keys each enabled rule reads without a default. Rules not
# listed here fall back to documented defaults for every key.
_REQUIRED_RULE_KEYS: dict[str, tuple[str, ...]] = {
    "revenue_band": ("ratio_lower", "ratio_upper"),
    "labor_pct_band": ("bands_by_profile",),
    "avg_ticket_band": ("bands_by_profile",),
    "transactions_band": ("ratio_lower", "ratio_upper"),
    "yoy_comp": ("ratio_lower", "ratio_upper"),
    "revenue_zscore_28d": ("zscore_threshold",),
    "gross_margin_band": ("regular", "promotion"),
}
_REQUIRED_SUB_BAND_KEYS: dict[str, tuple[str, ...]] = {
    "gross_margin_band": ("center", "half_width"),
}
_REQUIRED_PROFILE_BAND_KEYS: dict[str, tuple[str, ...]] = {
    "labor_pct_band": ("center", "half_width_pp"),
    "avg_ticket_band": ("center", "band_pct"),
}


def _validate_required_keys(rules: dict, path: Path) -> None:
    for rule_id, keys in _REQUIRED_RULE_KEYS.items():
        rule_cfg = rules.get(rule_id) or {}
        if not rule_cfg.get("enabled", False):
            continue
        missing = [k for k in keys if k not in rule_cfg]
        if missing:
            raise DetectionConfigError(
                "rule is missing a required key",
                path=str(path), rule_id=rule_id, missing_keys=missing,
            )
        sub_keys = _REQUIRED_SUB_BAND_KEYS.get(rule_id)
        if sub_keys is not None:
            for sub in keys:
                missing = [k for k in sub_keys if k not in (rule_cfg[sub] or {})]
                if missing:
                    raise DetectionConfigError(
                        "band is missing a required key",
                        path=str(path), rule_id=rule_id, band=sub,
                        missing_keys=missing,
                    )
        band_keys = _REQUIRED_PROFILE_BAND_KEYS.get(rule_id)
        if band_keys is None:
            continue
        for profile, band in rule_cfg["bands_by_profile"].items():
            missing = [k for k in band_keys if k not in (band or {})]
            if missing:
                raise DetectionConfigError(
                    "profile band is missing a required key",
                    path=str(path), rule_id=rule_id, profile=profile,
                    missing_keys=missing,
                )


def _validate_profile_keys(rule_cfg: dict, path: Path, rule_id: str) -> None:
    """``bands_by_profile`` maps profile names (non-empty strings) to bands."""
    bands = rule_cfg.get("bands_by_profile", {})
    if bands is None or not isinstance(bands, dict):
        raise DetectionConfigError(
            "bands_by_profile must map trade area profiles to bands",
            path=str(path), rule_id=rule_id,
        )
    bad = sorted(repr(k) for k in bands if not isinstance(k, str) or not k.strip())
    if bad:
        raise DetectionConfigError(
            "bands_by_profile keys must be trade area profile names",
            path=str(path), rule_id=rule_id, keys=bad,
        )


# ==============================================================================
# Orchestrator
# ==============================================================================


def run_all_rules(
    metrics_df: pd.DataFrame,
    dim_stores_df: pd.DataFrame,
    rules_config: dict,
    *,
    department_metrics_df: pd.DataFrame | None = None,
    promotions_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Evaluate every enabled rule and return the combined anomaly flags.

    The statistical-band rules run against ``metrics_df`` (store-day
    grain). The ``department_coverage``, ``gross_margin_band``, and
    ``department_reconciliation`` rules run against
    ``department_metrics_df`` (store-day-department grain) when that frame
    is supplied; when it is ``None`` they are skipped, leaving the
    band-rule output unchanged. ``department_reconciliation`` additionally
    needs the store-day frame to compare the two grains, so it receives the
    enriched store-day frame alongside the department frame.

    ``gross_margin_band`` also needs ``promotions_df`` (columns
    ``department_id, start_date, end_date``, chain-wide, end date
    inclusive): a department row under an active promotion is judged
    against the promotion band, every other row against the regular band.

    Returns a DataFrame whose columns are exactly
    :data:`ANOMALY_FLAG_COLUMNS`, sorted by ``(date, store_id, rule_id)``.

    Raises
    ------
    DetectionInputError
        When a ``store_id`` in ``metrics_df`` is absent from
        ``dim_stores_df``, or when a store's ``trade_area_profile`` has
        no band in an enabled profile-keyed rule (that store would
        otherwise be skipped by three rules without a word), or when
        ``gross_margin_band`` runs without ``promotions_df``.
    """
    metrics_ids = set(int(x) for x in metrics_df["store_id"].unique()) \
        if len(metrics_df) else set()
    dim_ids = set(int(x) for x in dim_stores_df["store_id"].unique())
    orphans = sorted(metrics_ids - dim_ids)
    if orphans:
        raise DetectionInputError(
            "metrics_df references store_ids not in dim_stores",
            orphan_store_ids=orphans,
        )

    periods = rule_periods(rules_config)
    for period in periods:
        _check_store_profiles_have_bands(
            metrics_ids, dim_stores_df, {"rules": period.rules},
        )

    enriched = metrics_df.merge(
        dim_stores_df[["store_id", "base_daily_revenue", "trade_area_profile"]],
        on="store_id",
        how="left",
    )

    severity_cfg = rules_config.get("severity", {"info_max": 1.0, "warning_max": 2.0})
    rules_cfg = rules_config["rules"]
    # transactions_band's expected count uses the original ticket centers
    # in every period: a revision of avg_ticket_band for price inflation
    # must not move the expected number of transactions.
    avg_ticket_centers = _profile_to_avg_ticket(rules_config)

    flags: list[dict] = []
    for rule_id, rule_func in _RULE_FUNCS.items():
        if rule_id in REVISABLE_RULE_IDS and len(periods) > 1:
            for period in periods:
                rule_cfg = period.rules.get(rule_id, {})
                if not rule_cfg.get("enabled", False):
                    continue
                flags.extend(rule_func(
                    enriched[_in_period(enriched["date"], period)], rule_cfg,
                    severity_cfg, avg_ticket_centers=avg_ticket_centers,
                ))
            continue
        rule_cfg = rules_cfg.get(rule_id, {})
        if not rule_cfg.get("enabled", False):
            continue
        flags.extend(
            rule_func(
                enriched, rule_cfg, severity_cfg,
                avg_ticket_centers=avg_ticket_centers,
            )
        )

    dept_cfg = rules_cfg.get("department_coverage", {})
    if dept_cfg.get("enabled", False) and department_metrics_df is not None:
        flags.extend(_department_coverage(department_metrics_df, dept_cfg))

    margin_cfg = rules_cfg.get("gross_margin_band", {})
    if margin_cfg.get("enabled", False) and department_metrics_df is not None:
        if promotions_df is None:
            raise DetectionInputError(
                "gross_margin_band needs the promotions table to tell promoted "
                "department rows from regular ones",
                rule_id="gross_margin_band",
            )
        promoted = active_promotion_mask(department_metrics_df, promotions_df)
        for period in periods:
            period_cfg = period.rules.get("gross_margin_band", {})
            if not period_cfg.get("enabled", False):
                continue
            keep = _in_period(department_metrics_df["date"], period).to_numpy()
            flags.extend(_gross_margin_band(
                department_metrics_df[keep], promoted[keep], period_cfg, severity_cfg,
            ))

    recon_cfg = rules_cfg.get("department_reconciliation", {})
    if recon_cfg.get("enabled", False) and department_metrics_df is not None:
        flags.extend(
            _department_reconciliation(enriched, department_metrics_df, recon_cfg)
        )

    return _flags_to_frame(flags)


def detect_range(
    history_metrics_df: pd.DataFrame,
    metrics_df: pd.DataFrame,
    department_metrics_df: pd.DataFrame | None,
    dim_stores_df: pd.DataFrame,
    rules_config: dict,
    *,
    start: date,
    end: date,
    promotions_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Flags for the dates ``start`` through ``end``, using earlier store rows.

    ``metrics_df`` and ``department_metrics_df`` hold the range's own
    rows. ``history_metrics_df`` holds the store rows already loaded
    before ``start``, which the two look-back rules need: ``yoy_comp``
    reads the row 364 days back and ``revenue_zscore_28d`` the 28 rows
    before the day. The department rules judge each store-day on its own
    rows, so they need no history.

    History needs only the :data:`HISTORY_DAYS` (364) days before
    ``start``: the z-score takes each window's mean and deviation from
    that window's own values (:func:`trailing_window_stats`), so where
    the series begins cannot move a bit, and the flags equal a batch run
    over the same data to the bit (``tests/test_detect_range.py``). Older
    rows may be passed and change nothing.

    Returns flags for the range only, in the batch order
    (``date, store_id, rule_id``).

    Raises
    ------
    DetectionInputError
        When a range row falls outside ``start..end``, or when history is
        not empty and does not run up to the day before ``start``: a hole
        would shift both look-back windows.
    """
    if end < start:
        raise DetectionInputError(
            "detection range ends before it starts",
            start=start.isoformat(), end=end.isoformat(),
        )
    frames = [("store", metrics_df)]
    if department_metrics_df is not None:
        frames.append(("department", department_metrics_df))
    for label, frame in frames:
        if len(frame) and (min(frame["date"]) < start or max(frame["date"]) > end):
            raise DetectionInputError(
                f"{label} rows outside the range",
                start=start.isoformat(), end=end.isoformat(),
            )
    history = history_metrics_df[history_metrics_df["date"] < start]
    if len(history) and max(history["date"]) != start - timedelta(days=1):
        raise DetectionInputError(
            "history ends before the day before the range",
            history_end=max(history["date"]).isoformat(),
            start=start.isoformat(),
        )

    combined = pd.concat(
        [history[list(metrics_df.columns)], metrics_df], ignore_index=True,
    ).sort_values(["date", "store_id"], kind="mergesort").reset_index(drop=True)

    flags = run_all_rules(
        combined, dim_stores_df, rules_config,
        department_metrics_df=department_metrics_df,
        promotions_df=promotions_df,
    )
    in_range = (flags["date"] >= start) & (flags["date"] <= end)
    return flags[in_range].reset_index(drop=True)


def _check_store_profiles_have_bands(
    store_ids: set[int], dim_stores_df: pd.DataFrame, rules_config: dict,
) -> None:
    rules_cfg = rules_config.get("rules", {})
    profiles = dict(zip(
        dim_stores_df["store_id"].astype(int), dim_stores_df["trade_area_profile"],
    ))
    # transactions_band reads its per-profile ticket center from
    # avg_ticket_band, so it needs the same profile coverage.
    band_source = {
        "labor_pct_band": "labor_pct_band",
        "avg_ticket_band": "avg_ticket_band",
        "transactions_band": "avg_ticket_band",
    }
    for rule_id, source in band_source.items():
        rule_cfg = rules_cfg.get(rule_id) or {}
        if not rule_cfg.get("enabled", False):
            continue
        bands = (rules_cfg.get(source) or {}).get("bands_by_profile") or {}
        unbanded = sorted(s for s in store_ids if profiles.get(s) not in bands)
        if unbanded:
            named = ", ".join(f"store {s} (profile {profiles.get(s)})" for s in unbanded)
            raise DetectionInputError(
                f"{named}: no {source} band for this trade area profile in the "
                f"rules file; add it under {source}.bands_by_profile",
                rule_id=rule_id,
                store_ids=unbanded,
                profiles=sorted({str(profiles.get(s)) for s in unbanded}),
            )


# ==============================================================================
# Per-rule evaluators
# ==============================================================================


def _revenue_band(
    enriched: pd.DataFrame, rule_cfg: dict, severity_cfg: dict,
    *, avg_ticket_centers: dict[str, float] | None = None,
) -> list[dict]:
    """total_sales against [ratio_lower, ratio_upper] x base_daily_revenue."""
    expected = _floats(enriched["base_daily_revenue"])
    low = expected * float(rule_cfg["ratio_lower"])
    high = expected * float(rule_cfg["ratio_upper"])
    return _band_flags(
        enriched, "revenue_band", _floats(enriched["total_sales"]),
        low, high, (high - low) / 2.0, severity_cfg,
    )


def _labor_pct_band(
    enriched: pd.DataFrame, rule_cfg: dict, severity_cfg: dict,
    *, avg_ticket_centers: dict[str, float] | None = None,
) -> list[dict]:
    """labor_cost_pct against the profile's center +/- half_width_pp.
    Closed days (no sales) and days without a labor figure are skipped."""
    bands = rule_cfg["bands_by_profile"]
    center = _by_profile(enriched, {p: b["center"] for p, b in bands.items()})
    half_width = _by_profile(enriched, {p: b["half_width_pp"] for p, b in bands.items()})
    actual = _floats(enriched["labor_cost_pct"])
    keep = _trading(enriched) & ~np.isnan(actual) & ~np.isnan(center)
    return _band_flags(
        enriched[keep], "labor_pct_band", actual[keep],
        center[keep] - half_width[keep], center[keep] + half_width[keep],
        half_width[keep], severity_cfg,
    )


def _avg_ticket_band(
    enriched: pd.DataFrame, rule_cfg: dict, severity_cfg: dict,
    *, avg_ticket_centers: dict[str, float] | None = None,
) -> list[dict]:
    """avg_basket_size against the profile's center +/- center x band_pct.
    Closed days and days without a basket size are skipped."""
    bands = rule_cfg["bands_by_profile"]
    center = _by_profile(enriched, {p: b["center"] for p, b in bands.items()})
    band_pct = _by_profile(enriched, {p: b["band_pct"] for p, b in bands.items()})
    half_width = center * band_pct
    actual = _floats(enriched["avg_basket_size"])
    keep = _trading(enriched) & ~np.isnan(actual) & ~np.isnan(center)
    return _band_flags(
        enriched[keep], "avg_ticket_band", actual[keep],
        center[keep] - half_width[keep], center[keep] + half_width[keep],
        half_width[keep], severity_cfg,
    )


def _transactions_band(
    enriched: pd.DataFrame, rule_cfg: dict, severity_cfg: dict,
    *, avg_ticket_centers: dict[str, float] | None = None,
) -> list[dict]:
    """transaction_count against [ratio_lower, ratio_upper] x the expected
    count, base_daily_revenue / the profile's ticket center. Closed days
    are skipped."""
    center_ticket = _by_profile(enriched, avg_ticket_centers or {})
    keep = _trading(enriched) & ~np.isnan(center_ticket)
    expected = _floats(enriched["base_daily_revenue"])[keep] / center_ticket[keep]
    low = expected * float(rule_cfg["ratio_lower"])
    high = expected * float(rule_cfg["ratio_upper"])
    return _band_flags(
        enriched[keep], "transactions_band", _floats(enriched["transaction_count"])[keep],
        low, high, (high - low) / 2.0, severity_cfg,
    )


def _yoy_comp(
    enriched: pd.DataFrame, rule_cfg: dict, severity_cfg: dict,
    *, avg_ticket_centers: dict[str, float] | None = None,
) -> list[dict]:
    """total_sales over the same store's total_sales :data:`YOY_LAG_DAYS`
    earlier, against [ratio_lower, ratio_upper]. Days without that prior
    row, or whose prior row had no sales, are skipped."""
    ratio_lower = float(rule_cfg["ratio_lower"])
    ratio_upper = float(rule_cfg["ratio_upper"])
    sales = _floats(enriched["total_sales"])
    store_ids = enriched["store_id"].to_numpy(dtype=np.int64)
    dates = list(enriched["date"])
    by_store_day = pd.Index(list(zip(store_ids, dates)))
    # A repeated store-day keeps its last value, as a dict lookup would.
    last = ~by_store_day.duplicated(keep="last")
    lookup = pd.Index(by_store_day[last])
    prior_sales_all = sales[last]
    lag = timedelta(days=YOY_LAG_DAYS)
    position = lookup.get_indexer([(s, d - lag) for s, d in zip(store_ids, dates)])
    found = position >= 0
    prior_sales = np.where(found, prior_sales_all[position], np.nan)
    keep = found & (prior_sales != 0)
    ratio = sales[keep] / prior_sales[keep]
    count = int(keep.sum())
    return _band_flags(
        enriched[keep], "yoy_comp", ratio,
        np.full(count, ratio_lower), np.full(count, ratio_upper),
        np.full(count, (ratio_upper - ratio_lower) / 2.0), severity_cfg,
    )


def trailing_window_stats(
    values: np.ndarray, window: int, min_periods: int,
) -> tuple[np.ndarray, np.ndarray]:
    """Mean and sample standard deviation (ddof=1) of the up to ``window``
    values before each position, from that window's values alone.

    Position ``i`` uses ``values[max(0, i - window):i]``; with fewer than
    ``min_periods`` values its mean and deviation are NaN. Each window is
    summed on its own, in the same order wherever the series starts, so a
    window's statistics depend on its values and nothing else: cutting
    older history leaves them bit for bit the same. (A running rolling
    sum, as pandas computes one, carries rounding from the start of the
    series into every later window.)
    """
    values = np.asarray(values, dtype=np.float64)
    count = len(values)
    mean = np.full(count, np.nan)
    std = np.full(count, np.nan)
    if count == 0:
        return mean, std
    # Full windows, all at once: row j of the view is values[j:j + window],
    # the window before position j + window.
    if count > window:
        full = np.lib.stride_tricks.sliding_window_view(values[:-1], window)
        full_mean = full.sum(axis=1) / window
        deviation = full - full_mean[:, None]
        mean[window:] = full_mean
        std[window:] = np.sqrt((deviation * deviation).sum(axis=1) / (window - 1))
    # The first positions see a shorter window (a store's first weeks).
    for i in range(max(min_periods, 1), min(window - 1, count - 1) + 1):
        part = values[:i]
        part_mean = part.sum() / i
        mean[i] = part_mean
        if i > 1:
            deviation = part - part_mean
            std[i] = np.sqrt((deviation * deviation).sum() / (i - 1))
    return mean, std


def _revenue_zscore_28d(
    enriched: pd.DataFrame, rule_cfg: dict, severity_cfg: dict,
    *, avg_ticket_centers: dict[str, float] | None = None,
) -> list[dict]:
    """Flag store-days whose ``total_sales`` is far from the store's recent baseline.

    For each store-day, the mean and sample standard deviation of
    ``total_sales`` over the store's prior ``window_days`` rows (the
    current row is excluded from its own window, the same shape as
    ``yoy_comp`` comparing against an independent row 364 days earlier)
    are computed from that window alone (:func:`trailing_window_stats`).
    A store-day fires when the resulting ``|z|`` is at least
    ``zscore_threshold``.

    Semantics of ``min_history_days``: counts prior observations
    excluding the current row. With ``min_history_days=14`` a store's
    earliest evaluable day is its 15th observation, so a store that opens
    part-way through the data is judged from its 15th day, on a window of
    14 to 28 rows until it has 28. Rows with fewer prior observations are
    silently skipped, the same way ``yoy_comp`` silently skips dates
    without a T-364 row. Rows whose window deviation is zero are also
    skipped: z-score is undefined when the recent history is constant.

    Flag fields mirror the band-rule shape for portability:
    ``expected_low`` and ``expected_high`` both carry the window mean
    (the point-estimate baseline this rule learned), ``actual_value``
    is the observed ``total_sales``, ``distance_from_band`` is
    ``|actual - mean|`` in dollars, and ``severity_score`` is
    ``|z|``, a unitless distance in stddev-multiples rather than a
    distance in band-half-widths.
    """
    window = int(rule_cfg.get("window_days", 28))
    min_periods = int(rule_cfg.get("min_history_days", 14))
    threshold = float(rule_cfg["zscore_threshold"])

    if len(enriched) == 0:
        return []

    df = enriched[["date", "store_id", "total_sales"]].sort_values(
        ["store_id", "date"], kind="mergesort",
    ).reset_index(drop=True)
    actual = _floats(df["total_sales"])
    window_mean = np.full(len(df), np.nan)
    window_std = np.full(len(df), np.nan)
    for positions in df.groupby("store_id", sort=False).indices.values():
        window_mean[positions], window_std[positions] = trailing_window_stats(
            actual[positions], window, min_periods,
        )

    valid = ~np.isnan(window_mean) & ~np.isnan(window_std) & (window_std > 0)
    with np.errstate(divide="ignore", invalid="ignore"):
        abs_z = np.abs((actual - window_mean) / window_std)
    fire = valid & (abs_z >= threshold)
    if not fire.any():
        return []

    fired_mean = window_mean[fire]
    fired_actual = actual[fire]
    fired_abs_z = abs_z[fire]
    fired = pd.DataFrame({
        "date": df["date"].to_numpy()[fire],
        "store_id": df["store_id"].to_numpy(dtype=np.int64)[fire],
        "rule_id": "revenue_zscore_28d",
        "actual_value": fired_actual,
        "expected_low": fired_mean,
        "expected_high": fired_mean,
        "distance_from_band": np.abs(fired_actual - fired_mean),
        "severity_score": fired_abs_z,
        "severity_level": _zscore_severity(fired_abs_z),
    })
    return fired.to_dict("records")


def _zscore_severity(abs_z: np.ndarray) -> np.ndarray:
    """Bucket ``|z|`` into info / warning / critical for the z-score rule.

    The cutoffs (3 and 4) are the rule's own thresholds and are
    independent of the band rules' ``severity_cfg`` ladder, which is
    expressed in band-half-widths rather than stddev-multiples.
    """
    levels = np.full(len(abs_z), "info", dtype=object)
    levels[abs_z >= 3.0] = "warning"
    levels[abs_z >= 4.0] = "critical"
    return levels


def _department_coverage(
    department_metrics_df: pd.DataFrame, rule_cfg: dict,
) -> list[dict]:
    """Flag store-days whose department-grain shape is irregular.

    Unlike the band rules this evaluates the department-grain frame, one
    group per ``(date, store_id)``. A store-day fires when its department
    row count is not ``expected_row_count`` or, when ``detect_duplicates``
    is set, when a ``department_id`` is repeated within the store-day.

    One flag is emitted per offending store-day. ``actual_value`` carries
    the observed row count, which keeps the missing-department case (count
    below expected) and the duplicated-department case (count above
    expected) distinguishable in the flags output. ``severity_score`` is a
    fixed ``1.0`` rather than a graded distance: a structural irregularity
    is binary, not a position on a band.
    """
    if department_metrics_df is None or len(department_metrics_df) == 0:
        return []

    expected = int(rule_cfg.get("expected_row_count", 10))
    detect_duplicates = bool(rule_cfg.get("detect_duplicates", True))
    severity_level = str(rule_cfg.get("severity_level", "warning"))

    flags: list[dict] = []
    for group_key, group in department_metrics_df.groupby(
        ["date", "store_id"], sort=True,
    ):
        d, store_id = _store_day(group_key)
        row_count = len(group)
        has_duplicate = bool(group["department_id"].duplicated().any())
        count_off = row_count != expected
        if not count_off and not (detect_duplicates and has_duplicate):
            continue
        flags.append({
            "date": d,
            "store_id": int(store_id),
            "rule_id": "department_coverage",
            "actual_value": float(row_count),
            "expected_low": float(expected),
            "expected_high": float(expected),
            "distance_from_band": float(abs(row_count - expected)),
            "severity_score": 1.0,
            "severity_level": severity_level,
        })
    return flags


def active_promotion_mask(
    department_metrics_df: pd.DataFrame, promotions_df: pd.DataFrame,
) -> np.ndarray:
    """True for each department row whose department has a promotion
    running on that date (``start_date <= date <= end_date``).

    Promotions are chain-wide, keyed by department and date range, which
    is how the sim writes them.
    """
    if len(department_metrics_df) == 0:
        return np.zeros(0, dtype=bool)
    active: set[tuple[date, int]] = set()
    for row in _rows(promotions_df):
        d = pd.Timestamp(row.start_date).date()
        end = pd.Timestamp(row.end_date).date()
        while d <= end:
            active.add((d, int(row.department_id)))
            d += timedelta(days=1)
    dates = [pd.Timestamp(x).date() for x in department_metrics_df["date"]]
    return np.array([
        (d, int(dept)) in active
        for d, dept in zip(dates, department_metrics_df["department_id"])
    ], dtype=bool)


def _gross_margin_band(
    department_metrics_df: pd.DataFrame,
    promoted: np.ndarray,
    rule_cfg: dict,
    severity_cfg: dict,
) -> list[dict]:
    """Flag store-days carrying a department gross-margin outlier.

    Gross margin exists only at department grain, so this rule evaluates
    the department frame one group per ``(date, store_id)``. Each row is
    judged against its own band: ``promotion`` when its department has an
    active promotion that day (``promoted``), ``regular`` otherwise.
    Promotions legitimately cut margin, down to below cost for a loss
    leader, so one band for both would either flag routine promotions or
    miss bad margins on regular rows.

    One flag per offending store-day, carrying the department furthest
    past its band's edge; ``expected_low`` / ``expected_high`` are that
    band's edges and ``severity_score = distance / half_width`` reuses the
    band ladder.
    """
    if department_metrics_df is None or len(department_metrics_df) == 0:
        return []

    bands = {}
    for key in ("regular", "promotion"):
        center = float(rule_cfg[key]["center"])
        half = float(rule_cfg[key]["half_width"])
        bands[key] = (center - half, center + half, half)

    promoted = np.asarray(promoted, dtype=bool)
    margin = _floats(department_metrics_df["gross_margin_pct"])
    low = np.where(promoted, bands["promotion"][0], bands["regular"][0])
    high = np.where(promoted, bands["promotion"][1], bands["regular"][1])
    half_width = np.where(promoted, bands["promotion"][2], bands["regular"][2])
    outside = ~np.isnan(margin) & ~((low <= margin) & (margin <= high))
    if not outside.any():
        return []
    candidates = pd.DataFrame({
        "date": department_metrics_df["date"].to_numpy()[outside],
        "store_id": department_metrics_df["store_id"].to_numpy(dtype=np.int64)[outside],
        "distance": _distance_past(margin[outside], low[outside], high[outside]),
    })
    # The department furthest past its band's edge; the first one in the
    # frame on a tie (idxmax returns the first maximum).
    worst = candidates.groupby(["date", "store_id"], sort=True)["distance"].idxmax()
    pick = worst.to_numpy()
    rows = candidates.iloc[pick]
    return _flag_records(
        rows, "gross_margin_band", margin[outside][pick], low[outside][pick],
        high[outside][pick], half_width[outside][pick], severity_cfg,
    )


def _department_reconciliation(
    enriched: pd.DataFrame, department_metrics_df: pd.DataFrame, rule_cfg: dict,
) -> list[dict]:
    """Flag store-days whose department net_sales do not sum to the store total.

    A cross-grain integrity check: a store-day's ``total_sales`` must equal
    the sum of its department-grain ``net_sales``. The sim engine derives
    the store total from department detail, so in clean data the two grains
    agree to floating-point precision (the largest residual across
    well-formed store-days is on the order of 1e-11). A store-day fires when
    the absolute difference exceeds ``tolerance`` dollars.

    Tolerance choice: the smallest injected integrity breach shifts a
    department's ``net_sales`` by about $50, while legitimate residual is
    sub-cent rounding from aggregating two-decimal currency values. A $1.00
    default sits well inside that gap: wide enough to absorb rounding,
    tight enough that no injected mismatch slips through.

    Structural like :func:`_department_coverage`: the violation is binary,
    so ``severity_score`` is a fixed 1.0 and ``severity_level`` comes from
    config. ``actual_value`` carries the department sum and
    ``expected_low`` / ``expected_high`` the store total, so the direction
    and size of the mismatch stay legible. Skipped cleanly when no
    department frame is supplied.

    Exact duplicate rows (every column equal) are counted once, as staging
    does. The sim injects such duplicates on purpose and
    :func:`_department_coverage` already flags them; summing both copies
    would double one department and raise a second flag for the same
    fault. A repeated key whose values differ is not an exact duplicate,
    so it still counts twice and still fires here.
    """
    if department_metrics_df is None or len(department_metrics_df) == 0:
        return []

    tolerance = float(rule_cfg.get("tolerance", 1.0))
    severity_level = str(rule_cfg.get("severity_level", "warning"))

    store_totals: dict[tuple[date, int], float] = {
        (row.date, int(row.store_id)): float(row.total_sales)
        for row in _rows(enriched)
    }

    dept_sums = department_metrics_df.drop_duplicates().groupby(
        ["date", "store_id"], sort=True,
    )["net_sales"].sum()

    flags: list[dict] = []
    for group_key, dept_sum in dept_sums.items():
        d, store_id = _store_day(group_key)
        store_total = store_totals.get((d, int(store_id)))
        if store_total is None:
            continue
        dept_sum = float(dept_sum)
        residual = abs(store_total - dept_sum)
        if residual <= tolerance:
            continue
        flags.append({
            "date": d,
            "store_id": int(store_id),
            "rule_id": "department_reconciliation",
            "actual_value": dept_sum,
            "expected_low": store_total,
            "expected_high": store_total,
            "distance_from_band": residual,
            "severity_score": 1.0,
            "severity_level": severity_level,
        })
    return flags


# The dispatch table covers the rules that evaluate against the
# store-day metrics frame: the five statistical-band rules plus the
# rolling-baseline z-score rule. The structural ``department_coverage``,
# ``gross_margin_band``, and ``department_reconciliation`` rules read the
# department-grain frame (the last also the store-day frame) and are
# invoked directly by :func:`run_all_rules`.
_RULE_FUNCS: dict[str, Callable[..., list[dict]]] = {
    "revenue_band":       _revenue_band,
    "labor_pct_band":     _labor_pct_band,
    "avg_ticket_band":    _avg_ticket_band,
    "transactions_band":  _transactions_band,
    "yoy_comp":           _yoy_comp,
    "revenue_zscore_28d": _revenue_zscore_28d,
}


# ==============================================================================
# Helpers
# ==============================================================================


def _in_period(dates: pd.Series, period: RulePeriod) -> pd.Series:
    """True for the dates inside ``period``."""
    keep = pd.Series(True, index=dates.index)
    if period.start is not None:
        keep &= dates >= period.start
    if period.end is not None:
        keep &= dates <= period.end
    return keep


def _rows(df: pd.DataFrame) -> Iterator[Any]:
    """``df.itertuples(index=False)`` with each row typed as ``Any``.

    Attribute access on the rows is by column name, which a type checker
    cannot see; the input column checks in ``detect_cli`` are what
    guarantee the columns and their types.
    """
    return df.itertuples(index=False)


def _store_day(key: object) -> tuple[date, int]:
    """Unpack a ``groupby(["date", "store_id"])`` key."""
    d, store_id = cast(tuple[date, Any], key)
    return d, int(store_id)


def _floats(values: pd.Series) -> np.ndarray:
    """A column as float64 (None and NA become NaN)."""
    return values.to_numpy(dtype=np.float64, na_value=np.nan)


def _by_profile(enriched: pd.DataFrame, values: dict[str, Any]) -> np.ndarray:
    """Each row's profile setting as float64; NaN where the profile has none."""
    as_float = {profile: float(v) for profile, v in values.items()}
    return _floats(enriched["trade_area_profile"].map(as_float))


def _trading(enriched: pd.DataFrame) -> np.ndarray:
    """True for store-days with sales (a closed day has no ratio to judge)."""
    return _floats(enriched["total_sales"]) != 0


def _distance_past(actual: np.ndarray, low: np.ndarray, high: np.ndarray) -> np.ndarray:
    """How far each value lies past the nearer edge of its band."""
    return np.where(actual < low, low - actual, actual - high)


def _band_flags(
    frame: pd.DataFrame,
    rule_id: str,
    actual: np.ndarray,
    low: np.ndarray,
    high: np.ndarray,
    half_width: np.ndarray,
    severity_cfg: dict,
) -> list[dict]:
    """Flags for the rows of ``frame`` whose ``actual`` lies outside the
    closed band ``[low, high]``; the arrays are aligned with the rows.

    The one definition of a band flag the band rules share: a value on an
    edge is inside, ``distance_from_band`` is the distance past the nearer
    edge, and ``severity_score`` is that distance in half-widths (infinite
    for a band of no width). Flags come back in frame order.
    """
    outside = ~((low <= actual) & (actual <= high))
    if not outside.any():
        return []
    return _flag_records(
        frame[outside], rule_id, actual[outside], low[outside], high[outside],
        half_width[outside], severity_cfg,
    )


def _flag_records(
    rows: pd.DataFrame,
    rule_id: str,
    actual: np.ndarray,
    low: np.ndarray,
    high: np.ndarray,
    half_width: np.ndarray,
    severity_cfg: dict,
) -> list[dict]:
    """Flag dicts for out-of-band ``rows``, scored on the band ladder."""
    distance = _distance_past(actual, low, high)
    with np.errstate(divide="ignore", invalid="ignore"):
        score = np.where(half_width > 0, distance / half_width, np.inf)
    return pd.DataFrame({
        "date": rows["date"].to_numpy(),
        "store_id": rows["store_id"].to_numpy(dtype=np.int64),
        "rule_id": rule_id,
        "actual_value": actual,
        "expected_low": low,
        "expected_high": high,
        "distance_from_band": distance,
        "severity_score": score,
        "severity_level": _severity_levels(score, severity_cfg),
    }).to_dict("records")


def _severity_levels(score: np.ndarray, severity_cfg: dict) -> np.ndarray:
    """``info`` up to ``info_max``, ``warning`` up to ``warning_max``,
    ``critical`` above (and for a NaN score)."""
    info_max = float(severity_cfg.get("info_max", 1.0))
    warning_max = float(severity_cfg.get("warning_max", 2.0))
    return np.where(
        score <= info_max, "info", np.where(score <= warning_max, "warning", "critical"),
    ).astype(object)


def _profile_to_avg_ticket(rules_config: dict | None) -> dict[str, float]:
    """Pull the per-profile avg_ticket centers out of avg_ticket_band config.

    Resolved by walking the rules_config; the transactions_band rule
    needs the same profile centers so they live in one place.
    """
    if not rules_config:
        return {}
    bands = rules_config.get("rules", {}).get("avg_ticket_band", {}).get(
        "bands_by_profile", {}
    )
    return {profile: float(b["center"]) for profile, b in bands.items()}


def _flags_to_frame(flags: list[dict]) -> pd.DataFrame:
    """Build the output DataFrame with deterministic dtypes and sort."""
    if not flags:
        empty = {
            "date":               pd.Series([], dtype="object"),
            "store_id":           pd.Series([], dtype="int64"),
            "rule_id":            pd.Series([], dtype="object"),
            "actual_value":       pd.Series([], dtype="float64"),
            "expected_low":       pd.Series([], dtype="float64"),
            "expected_high":      pd.Series([], dtype="float64"),
            "distance_from_band": pd.Series([], dtype="float64"),
            "severity_score":     pd.Series([], dtype="float64"),
            "severity_level":     pd.Series([], dtype="object"),
        }
        return pd.DataFrame(empty)[list(ANOMALY_FLAG_COLUMNS)]

    df = pd.DataFrame(flags)[list(ANOMALY_FLAG_COLUMNS)]
    df["store_id"] = df["store_id"].astype(np.int64)
    for col in ("actual_value", "expected_low", "expected_high",
                "distance_from_band", "severity_score"):
        df[col] = df[col].astype(np.float64)
    df["rule_id"] = df["rule_id"].astype(str)
    df["severity_level"] = df["severity_level"].astype(str)
    df = df.sort_values(["date", "store_id", "rule_id"]).reset_index(drop=True)
    return df
