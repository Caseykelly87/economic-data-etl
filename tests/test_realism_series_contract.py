"""The macro catalog keeps the series names of the sim's realism fixture.

The sim engine does not read this database. Its realism layer reads a
fixture it bundles, with the same columns as
raw.fact_economic_observations and these eleven series names, all monthly
FRED and BLS series. The names are a guard: the catalog here and that
fixture name the same series the same way, so the two can be compared
and the fixture refreshed from the same sources.

The annual ERS food-price forecasts are a different granularity, which is
why they live under ERS_FORECAST_* names; a forecast series reclaiming one
of these names would mix annual percentages with monthly index levels.
"""

from __future__ import annotations

from src.config import BLS_SERIES, ERS_CATEGORY_MAP, FRED_SERIES

# The realism fixture's series names, mirrored from the sim engine's
# REALISM_SERIES constant (knot_shore/realism.py). Update both together.
REALISM_SERIES_NAMES = {
    "SENTIMENT",
    "UNRATE",
    "AVG_WAGES",
    "ERS_ALL_FOOD",
    "ERS_FOOD_HOME",
    "ERS_FOOD_AWAY",
    "ERS_CEREALS",
    "ERS_MEATS",
    "ERS_DAIRY",
    "ERS_FRUITS_VEG",
    "ERS_BEVERAGES",
}


def test_macro_catalog_supplies_every_realism_series_name():
    supplied = set(FRED_SERIES) | set(BLS_SERIES)
    missing = REALISM_SERIES_NAMES - supplied
    assert not missing, (
        f"macro catalog no longer supplies realism series {sorted(missing)}; "
        "the sim engine's realism fixture names all of them"
    )


def test_forecast_series_names_stay_off_the_realism_names():
    forecast_names = set(ERS_CATEGORY_MAP.values())
    collisions = forecast_names & REALISM_SERIES_NAMES
    assert not collisions, (
        f"ERS forecast series {sorted(collisions)} collide with realism "
        "series names; annual percentages would mix into monthly index data"
    )


def test_realism_food_series_use_bls_monthly_cpi_ids():
    """The eight ERS_-named realism series must resolve to BLS CUUR* CPI
    indexes, monthly index levels, the granularity the multiplier math
    needs."""
    for name in REALISM_SERIES_NAMES:
        if not name.startswith("ERS_"):
            continue
        assert name in BLS_SERIES
        assert BLS_SERIES[name].startswith("CUUR"), (
            f"{name} maps to {BLS_SERIES[name]}, expected a CUUR* CPI index"
        )
