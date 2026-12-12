import csv
from pathlib import Path

import pandas as pd
import pytest

from src import transform
from src.config import ERS_CATEGORY_MAP

FRED_SERIES_MAP = {"UNRATE": "UNRATE", "PCE_NOMINAL": "PCEC"}
BLS_SERIES_MAP  = {"CPI_URBAN": "CUUR0000SA0", "AVG_WAGES": "CES0500000003"}


ERS_CATEGORY_MAP_TEST = {
    "All food":          "ERS_ALL_FOOD",
    "Food at home":      "ERS_FOOD_HOME",
    "Food away from home": "ERS_FOOD_AWAY",
}
ERS_SERIES_MAP_TEST = {sid: sid for sid in ERS_CATEGORY_MAP_TEST.values()}


# ==========================================================
# FRED Parsing Tests
# Function under test: transform.parse_fred_observations(data, series_id, series_name)
# ==========================================================

def test_parse_fred_expected_columns(raw_fred_json):
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert list(result.columns) == ["series_id", "series_name", "date", "value", "source"]


def test_parse_fred_row_count_matches_observations(raw_fred_json):
    """One row per observation, including rows where value is missing."""
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert len(result) == 3


def test_parse_fred_date_column_is_datetime(raw_fred_json):
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert pd.api.types.is_datetime64_any_dtype(result["date"])


def test_parse_fred_values_parsed_correctly(raw_fred_json):
    """The value column must carry the actual numbers from the response,
    not just the right dtype. raw_fred_json holds "5.0", ".", "5.2"."""
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert result["value"].dtype == "float64"
    by_date = result.set_index("date")["value"]
    assert by_date[pd.Timestamp("2024-01-01")] == pytest.approx(5.0)
    assert pd.isna(by_date[pd.Timestamp("2024-02-01")])  # "." becomes NaN
    assert by_date[pd.Timestamp("2024-03-01")] == pytest.approx(5.2)


def test_parse_fred_missing_value_dot_becomes_nan(raw_fred_json):
    """FRED encodes missing values as the string '.', not null. Must become NaN."""
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert pd.isna(result.loc[result["date"] == "2024-02-01", "value"].iloc[0])


def test_parse_fred_series_id_populated(raw_fred_json):
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert (result["series_id"] == "UNRATE").all()


def test_parse_fred_series_name_populated(raw_fred_json):
    result = transform.parse_fred_observations(raw_fred_json, "PCEC", "PCE_NOMINAL")
    assert (result["series_name"] == "PCE_NOMINAL").all()


def test_parse_fred_source_label_is_fred(raw_fred_json):
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    assert (result["source"] == "FRED").all()


def test_parse_fred_extra_api_fields_excluded(raw_fred_json):
    """realtime_start, realtime_end, and other FRED metadata must not appear as columns."""
    result = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    for unexpected in ("realtime_start", "realtime_end", "output_type", "limit"):
        assert unexpected not in result.columns


# ==========================================================
# BLS Parsing Tests
# Function under test: transform.parse_bls_batch(data, series_map)
# ==========================================================

def test_parse_bls_expected_columns(raw_bls_json):
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    assert list(result.columns) == ["series_id", "series_name", "date", "value", "source"]


def test_parse_bls_flattens_both_series(raw_bls_json):
    """Two series × 3 observations each = 6 total rows."""
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    assert len(result) == 6


def test_parse_bls_date_constructed_from_year_and_period(raw_bls_json):
    """year='2024' + period='M01' must produce 2024-01-01 as a datetime."""
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    jan = result[result["series_id"] == "CUUR0000SA0"].sort_values("date").iloc[0]
    assert jan["date"] == pd.Timestamp("2024-01-01")


def test_parse_bls_date_column_is_datetime(raw_bls_json):
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    assert pd.api.types.is_datetime64_any_dtype(result["date"])


def test_parse_bls_values_parsed_correctly(raw_bls_json):
    """Values must be the actual numbers, attached to the right month after
    the most-recent-first to oldest-first normalisation. raw_bls_json holds
    CUUR0000SA0 = 312.0/313.5/314.2 for Jan/Feb/Mar 2024."""
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    assert result["value"].dtype == "float64"
    cpi = result[result["series_id"] == "CUUR0000SA0"].set_index("date")["value"]
    assert cpi[pd.Timestamp("2024-01-01")] == pytest.approx(312.0)
    assert cpi[pd.Timestamp("2024-02-01")] == pytest.approx(313.5)
    assert cpi[pd.Timestamp("2024-03-01")] == pytest.approx(314.2)
    wages = result[result["series_id"] == "CES0500000003"].set_index("date")["value"]
    assert wages[pd.Timestamp("2024-01-01")] == pytest.approx(34.55)
    assert wages[pd.Timestamp("2024-03-01")] == pytest.approx(34.85)


def test_parse_bls_series_name_mapped_from_series_map(raw_bls_json):
    """Series ID 'CUUR0000SA0' must map to human-readable name 'CPI_URBAN'."""
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    cpi_rows = result[result["series_id"] == "CUUR0000SA0"]
    assert (cpi_rows["series_name"] == "CPI_URBAN").all()


def test_parse_bls_source_label_is_bls(raw_bls_json):
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    assert (result["source"] == "BLS").all()


def test_parse_bls_sorted_oldest_first(raw_bls_json):
    """BLS API returns most-recent-first. Output must be normalised to oldest-first."""
    result = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    cpi = result[result["series_id"] == "CUUR0000SA0"]["date"].tolist()
    assert cpi == sorted(cpi)

# ==========================================================
# ERS CSV Parsing Tests
# Function under test: transform.parse_ers_csv(data, category_map, start_year)
# ==========================================================

_ERS_RAW = {
    "rows": [
        {"Category": "All food",           "Year": "2024", "Annual": "2.1"},
        {"Category": "Food at home",        "Year": "2024", "Annual": "1.8"},
        {"Category": "Food away from home", "Year": "2024", "Annual": "4.2"},
        {"Category": "All food",            "Year": "2025", "Annual": "2.5"},
    ]
}


def test_parse_ers_csv_expected_columns():
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    assert list(result.columns) == ["series_id", "series_name", "date", "value", "source"]


def test_parse_ers_csv_maps_categories_to_series_ids():
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    assert "ERS_ALL_FOOD" in result["series_id"].values
    assert "ERS_FOOD_HOME" in result["series_id"].values


def test_parse_ers_csv_drops_unmapped_categories():
    """Categories not in category_map must not appear in the output."""
    raw = {
        "rows": [
            {"Category": "All food",           "Year": "2024", "Annual": "2.1"},
            {"Category": "Exotic imported teas","Year": "2024", "Annual": "9.9"},
        ]
    }
    result = transform.parse_ers_csv(raw, ERS_CATEGORY_MAP_TEST, 2024)
    assert len(result) == 1
    assert result.iloc[0]["series_id"] == "ERS_ALL_FOOD"


def test_parse_ers_csv_date_is_january_first():
    """Year 2024 must produce 2024-01-01."""
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    all_food = result[result["series_id"] == "ERS_ALL_FOOD"].sort_values("date")
    assert all_food.iloc[0]["date"] == pd.Timestamp("2024-01-01")


def test_parse_ers_csv_date_column_is_datetime():
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    assert pd.api.types.is_datetime64_any_dtype(result["date"])


def test_parse_ers_csv_values_parsed_correctly():
    """The Annual column resolves as the value, mapped to the right series.
    _ERS_RAW holds All food 2.1 (2024) / 2.5 (2025), Food at home 1.8,
    Food away from home 4.2."""
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    assert result["value"].dtype == "float64"
    all_food = result[result["series_id"] == "ERS_ALL_FOOD"].set_index("date")["value"]
    assert all_food[pd.Timestamp("2024-01-01")] == pytest.approx(2.1)
    assert all_food[pd.Timestamp("2025-01-01")] == pytest.approx(2.5)
    by_series = result.set_index("series_id")["value"]
    assert by_series["ERS_FOOD_HOME"] == pytest.approx(1.8)
    assert by_series["ERS_FOOD_AWAY"] == pytest.approx(4.2)


def test_parse_ers_csv_source_label():
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    assert (result["source"] == "ERS").all()


def test_parse_ers_csv_filters_by_start_year():
    """Rows with Year < start_year must be excluded."""
    raw = {
        "rows": [
            {"Category": "All food", "Year": "2023", "Annual": "5.0"},
            {"Category": "All food", "Year": "2024", "Annual": "2.1"},
        ]
    }
    result = transform.parse_ers_csv(raw, ERS_CATEGORY_MAP_TEST, 2024)
    assert len(result) == 1
    assert result.iloc[0]["date"] == pd.Timestamp("2024-01-01")


def test_parse_ers_csv_empty_rows_returns_empty_dataframe():
    result = transform.parse_ers_csv({"rows": []}, ERS_CATEGORY_MAP_TEST, 2024)
    assert isinstance(result, pd.DataFrame)
    assert len(result) == 0
    assert list(result.columns) == ["series_id", "series_name", "date", "value", "source"]


def test_parse_ers_csv_unrecognised_layout_raises_and_names_the_columns():
    """A file in neither known layout is an upstream change someone has to
    look at; the error says what the file held instead of an empty parse."""
    with pytest.raises(ValueError, match=r"layout not recognised.*'Foo'"):
        transform.parse_ers_csv({"rows": [{"Foo": "bar"}]}, ERS_CATEGORY_MAP_TEST, 2024)


def test_parse_ers_long_layout_without_annual_attributes_raises():
    """Long-layout rows whose attributes carry no annual or forecast value
    mean ERS renamed the attributes; that must fail loudly too."""
    raw = {"rows": [{
        "Top-level": "All food", "Aggregate": "", "Mid-level": "", "Low-level": "",
        "Disaggregate": "", "Attribute": "Forecast 2026", "Unit": "Percent change",
        "Value": "2.9",
    }]}
    expected = r"no annual or forecast-midpoint attributes.*Forecast 2026"
    with pytest.raises(ValueError, match=expected):
        transform.parse_ers_csv(raw, ERS_CATEGORY_MAP_TEST, 2024)


def test_parse_ers_csv_sorted_oldest_first():
    result = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    dates = result["date"].tolist()
    assert dates == sorted(dates)


# ERS publishes the outlook in a long layout: five hierarchy columns
# (Top-level .. Disaggregate), then Attribute, Unit, Value. The fixtures
# are trimmed copies of two releases; the March one still used the older
# "Mid point of prediction interval" wording.
_ERS_FIXTURES = Path(__file__).parent / "fixtures" / "ers"


def _ers_fixture(name: str) -> dict:
    """Read a captured ERS file the way fetch_ers_price_outlook does."""
    with open(_ERS_FIXTURES / name, newline="", encoding="utf-8") as f:
        return {"rows": [dict(row) for row in csv.DictReader(f)]}


def _ers_values(result: pd.DataFrame, series_id: str) -> dict:
    rows = result[result["series_id"] == series_id]
    return {d.year: v for d, v in zip(rows["date"], rows["value"])}


def test_parse_ers_long_layout_reads_annual_actuals_and_forecast_midpoints():
    """Published annual changes and forecast-interval midpoints become one
    value per series and year; the interval bounds and the monthly,
    year-to-date and 20-year attributes are not annual values."""
    result = transform.parse_ers_csv(
        _ers_fixture("cpi_forecasts_2026_10.csv"), ERS_CATEGORY_MAP, 2024,
    )
    assert list(result.columns) == ["series_id", "series_name", "date", "value", "source"]
    assert _ers_values(result, "ERS_FORECAST_ALL_FOOD") == pytest.approx(
        {2024: 2.3, 2025: 2.9, 2026: 2.9, 2027: 3.0}
    )
    assert _ers_values(result, "ERS_FORECAST_DAIRY") == pytest.approx(
        {2024: -0.2, 2025: 0.8, 2026: -0.1, 2027: 0.5}
    )
    assert {"ERS_FORECAST_ALL_FOOD", "ERS_FORECAST_FOOD_HOME", "ERS_FORECAST_DAIRY"} <= set(
        result["series_id"]
    )
    assert (result.groupby("series_id").size() == 4).all()
    assert (result["series_name"] == result["series_id"]).all()
    assert (result["source"] == "ERS").all()
    assert result["date"].tolist() == sorted(result["date"].tolist())


def test_parse_ers_long_layout_maps_the_current_beverages_name():
    """ERS labels the beverages category "Nonalcoholic beverages"; it must
    still land on the configured beverages series."""
    result = transform.parse_ers_csv(
        _ers_fixture("cpi_forecasts_2026_10.csv"), ERS_CATEGORY_MAP, 2024,
    )
    assert _ers_values(result, "ERS_FORECAST_BEVERAGES") == pytest.approx(
        {2024: 2.0, 2025: 3.8, 2026: 4.2, 2027: 3.2}
    )


def test_parse_ers_long_layout_names_a_row_by_its_deepest_level():
    """A Beef and veal row sits under "Meats, poultry, and fish"; it must
    not be read as the parent category."""
    result = transform.parse_ers_csv(
        _ers_fixture("cpi_forecasts_2026_03.csv"), ERS_CATEGORY_MAP, 2024,
    )
    assert _ers_values(result, "ERS_FORECAST_MEATS") == pytest.approx(
        {2024: 1.7, 2025: 4.7, 2026: 2.9}
    )


def test_parse_ers_long_layout_accepts_the_older_midpoint_wording():
    """The March release spelt it "Mid point of prediction interval"."""
    result = transform.parse_ers_csv(
        _ers_fixture("cpi_forecasts_2026_03.csv"), ERS_CATEGORY_MAP, 2024,
    )
    assert _ers_values(result, "ERS_FORECAST_ALL_FOOD") == pytest.approx(
        {2024: 2.3, 2025: 2.9, 2026: 2.9}
    )


def test_parse_ers_long_layout_drops_years_before_start_year():
    result = transform.parse_ers_csv(
        _ers_fixture("cpi_forecasts_2026_03.csv"), ERS_CATEGORY_MAP, 2025,
    )
    assert set(_ers_values(result, "ERS_FORECAST_ALL_FOOD")) == {2025, 2026}


def test_parse_ers_long_layout_prefers_the_annual_actual_over_a_forecast():
    """Once ERS publishes the annual change for a year, that figure wins
    over a forecast midpoint for the same year."""
    base = {"Top-level": "All food", "Aggregate": "", "Mid-level": "",
            "Low-level": "", "Disaggregate": "", "Unit": "Percent change"}
    raw = {"rows": [
        {**base, "Attribute": "Midpoint of forecast interval 2026", "Value": "2.9"},
        {**base, "Attribute": "Annual 2026", "Value": "3.1"},
    ]}
    result = transform.parse_ers_csv(raw, ERS_CATEGORY_MAP, 2024)
    assert _ers_values(result, "ERS_FORECAST_ALL_FOOD") == pytest.approx({2026: 3.1})


# ==========================================================
# Dimension Table Tests
# Function under test: transform.build_dim_series(fred_series, bls_series)
# ==========================================================

def test_build_dim_series_expected_columns():
    result = transform.build_dim_series(FRED_SERIES_MAP, BLS_SERIES_MAP)
    assert list(result.columns) == ["series_id", "series_name", "source", "frequency"]


def test_build_dim_series_row_count():
    """One row per configured series across both sources."""
    result = transform.build_dim_series(FRED_SERIES_MAP, BLS_SERIES_MAP)
    expected = len(FRED_SERIES_MAP) + len(BLS_SERIES_MAP)
    assert len(result) == expected


def test_build_dim_series_fred_source_label():
    result = transform.build_dim_series(FRED_SERIES_MAP, BLS_SERIES_MAP)
    fred_rows = result[result["series_id"].isin(FRED_SERIES_MAP.values())]
    assert (fred_rows["source"] == "FRED").all()


def test_build_dim_series_bls_source_label():
    result = transform.build_dim_series(FRED_SERIES_MAP, BLS_SERIES_MAP)
    bls_rows = result[result["series_id"].isin(BLS_SERIES_MAP.values())]
    assert (bls_rows["source"] == "BLS").all()


def test_parse_bls_missing_value_dash_becomes_nan():
    """BLS encodes missing values as '-'. Must become NaN, not raise."""
    data = {
        "status": "REQUEST_SUCCEEDED",
        "Results": {
            "series": [{
                "seriesID": "CUUR0000SA0",
                "data": [
                    {"year": "2024", "period": "M01", "value": "312.0", "footnotes": [{}]},
                    {"year": "2024", "period": "M02", "value": "-",     "footnotes": [{}]},
                ],
            }]
        },
    }
    result = transform.parse_bls_batch(data, {"CPI_URBAN": "CUUR0000SA0"})
    feb_row = result[result["date"] == pd.Timestamp("2024-02-01")]
    assert pd.isna(feb_row["value"].iloc[0])


# ==========================================================
# Fact Table Combiner Tests
# Function under test: transform.combine_fact_tables(fred_frames, bls_frame)
# ==========================================================

def test_combine_fact_tables_combines_both_sources(raw_fred_json, raw_bls_json):
    fred_df = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    bls_df  = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    result  = transform.combine_fact_tables([fred_df], bls_df)
    assert set(result["source"].unique()) == {"FRED", "BLS"}


def test_combine_fact_tables_row_count(raw_fred_json, raw_bls_json):
    fred_df = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    bls_df  = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    result  = transform.combine_fact_tables([fred_df], bls_df)
    assert len(result) == len(fred_df) + len(bls_df)


def test_combine_fact_tables_sorted_by_date(raw_fred_json, raw_bls_json):
    fred_df = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    bls_df  = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    result  = transform.combine_fact_tables([fred_df], bls_df)
    dates   = result["date"].tolist()
    assert dates == sorted(dates)


def test_combine_fact_tables_accepts_multiple_fred_frames(raw_fred_json):
    fred_df1 = transform.parse_fred_observations(raw_fred_json, "UNRATE",   "UNRATE")
    fred_df2 = transform.parse_fred_observations(raw_fred_json, "FEDFUNDS", "MONEY_COST")
    empty_bls = pd.DataFrame(columns=["series_id", "series_name", "date", "value", "source"])
    result = transform.combine_fact_tables([fred_df1, fred_df2], empty_bls)
    assert len(result) == len(fred_df1) + len(fred_df2)


def test_build_dim_series_includes_ers_rows():
    result = transform.build_dim_series(
        FRED_SERIES_MAP, BLS_SERIES_MAP, ers_series=ERS_SERIES_MAP_TEST
    )
    ers_rows = result[result["source"] == "ERS"]
    assert len(ers_rows) == len(ERS_SERIES_MAP_TEST)


def test_build_dim_series_without_ers_arg():
    """Calling without ers_series must return only FRED and BLS rows."""
    result = transform.build_dim_series(FRED_SERIES_MAP, BLS_SERIES_MAP)
    assert len(result) == len(FRED_SERIES_MAP) + len(BLS_SERIES_MAP)
    assert "ERS" not in result["source"].values


def test_combine_fact_tables_with_extra_frames(raw_fred_json, raw_bls_json):
    fred_df  = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    bls_df   = transform.parse_bls_batch(raw_bls_json, BLS_SERIES_MAP)
    extra_df = transform.parse_ers_csv(_ERS_RAW, ERS_CATEGORY_MAP_TEST, 2024)
    result   = transform.combine_fact_tables([fred_df], bls_df, extra_frames=[extra_df])
    assert len(result) == len(fred_df) + len(bls_df) + len(extra_df)
    assert "ERS" in result["source"].values


def test_parse_bls_skips_the_m13_annual_average():
    """BLS appends an M13 annual average to some series. It is not a
    month, and parsing it as one would crash on month=13."""
    data = {"Results": {"series": [{
        "seriesID": "CUUR0000SA0",
        "data": [
            {"year": "2024", "period": "M13", "value": "313.0"},
            {"year": "2024", "period": "M12", "value": "315.6"},
        ],
    }]}}
    df = transform.parse_bls_batch(data, {"CPI_URBAN": "CUUR0000SA0"})
    assert df["date"].tolist() == [pd.Timestamp("2024-12-01")]
    assert df["value"].tolist() == [315.6]


def test_parse_bls_dates_quarterly_periods_at_the_start_of_the_quarter():
    """The Employment Cost Index is published by quarter (periods Q01 to
    Q04). Each observation is dated at the first day of its quarter, so a
    quarterly series loads rows instead of being dropped as not monthly."""
    data = {"Results": {"series": [{
        "seriesID": "CIU2020000000000I",
        "data": [
            {"year": "2025", "period": "Q01", "value": "171.2"},
            {"year": "2024", "period": "Q04", "value": "170.0"},
            {"year": "2024", "period": "Q03", "value": "169.1"},
            {"year": "2024", "period": "Q02", "value": "168.3"},
            {"year": "2024", "period": "Q01", "value": "167.0"},
        ],
    }]}}
    df = transform.parse_bls_batch(data, {"WAGE_INDEX": "CIU2020000000000I"})
    assert df["date"].tolist() == [
        pd.Timestamp("2024-01-01"), pd.Timestamp("2024-04-01"),
        pd.Timestamp("2024-07-01"), pd.Timestamp("2024-10-01"),
        pd.Timestamp("2025-01-01"),
    ]
    assert df["value"].tolist() == [167.0, 168.3, 169.1, 170.0, 171.2]
    assert (df["series_name"] == "WAGE_INDEX").all()


def test_parse_bls_skips_periods_that_are_neither_a_month_nor_a_quarter():
    data = {"Results": {"series": [{
        "seriesID": "X",
        "data": [
            {"year": "2024", "period": "Q05", "value": "1"},
            {"year": "2024", "period": "S01", "value": "2"},
            {"year": "2024", "period": "A01", "value": "3"},
            {"year": "2024", "period": "Q02", "value": "4"},
        ],
    }]}}
    df = transform.parse_bls_batch(data, {"X": "X"})
    assert df["date"].tolist() == [pd.Timestamp("2024-04-01")]


def test_dim_series_records_how_often_each_series_is_published():
    result = transform.build_dim_series(
        {"GDP_REAL": "GDPC1"}, {"WAGE_INDEX": "CIU2020000000000I", "CPI_URBAN": "CUUR0000SA0"},
        ers_series={"ERS_FORECAST_ALL_FOOD": "ERS_FORECAST_ALL_FOOD"},
        frequencies={
            "GDPC1": "quarterly", "CIU2020000000000I": "quarterly",
            "CUUR0000SA0": "monthly", "ERS_FORECAST_ALL_FOOD": "annual",
        },
    )
    assert dict(zip(result["series_id"], result["frequency"])) == {
        "GDPC1": "quarterly", "CIU2020000000000I": "quarterly",
        "CUUR0000SA0": "monthly", "ERS_FORECAST_ALL_FOOD": "annual",
    }


def test_every_configured_series_has_a_frequency():
    from src.config import BLS_SERIES, ERS_SERIES, FRED_SERIES, SERIES_FREQUENCY

    configured = {*FRED_SERIES.values(), *BLS_SERIES.values(), *ERS_SERIES.values()}
    assert set(SERIES_FREQUENCY) == configured
    assert set(SERIES_FREQUENCY.values()) <= {"monthly", "quarterly", "annual"}


# --- Empty payloads -------------------------------------------------------
# A FRED series with no observations after the watermark, or a BLS batch
# with no monthly rows, is a normal "nothing new" answer. It must parse to
# an empty frame with the usual columns and dtypes so the run can combine
# and load it, not raise a KeyError deep in pandas.

EMPTY_COLUMNS = ["series_id", "series_name", "date", "value", "source"]


def _assert_empty_typed(df):
    assert list(df.columns) == EMPTY_COLUMNS
    assert len(df) == 0
    assert str(df["date"].dtype).startswith("datetime64")
    assert df["value"].dtype == "float64"


def test_parse_fred_with_no_observations_is_an_empty_typed_frame():
    _assert_empty_typed(transform.parse_fred_observations({"observations": []}, "UNRATE", "UNRATE"))


def test_parse_bls_with_no_series_is_an_empty_typed_frame():
    _assert_empty_typed(transform.parse_bls_batch({"Results": {"series": []}}, {"X": "X"}))


def test_parse_bls_with_only_non_monthly_periods_is_an_empty_typed_frame():
    data = {"Results": {"series": [
        {"seriesID": "X", "data": [{"year": "2024", "period": "M13", "value": "1"}]},
    ]}}
    _assert_empty_typed(transform.parse_bls_batch(data, {"X": "X"}))


def test_empty_frames_combine_with_real_ones(raw_fred_json):
    real = transform.parse_fred_observations(raw_fred_json, "UNRATE", "UNRATE")
    empty = transform.parse_fred_observations({"observations": []}, "GDPC1", "GDP_REAL")
    combined = transform.combine_fact_tables([real, empty], None)
    assert len(combined) == len(real)
