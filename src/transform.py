import re

import pandas as pd


def empty_fact_frame() -> pd.DataFrame:
    """A fact frame with no rows and the usual dtypes.

    An empty payload is a normal answer (no FRED observations after the
    watermark, a BLS batch with no monthly or quarterly rows); returning
    this keeps the columns and dtypes the rest of the run expects.
    """
    return pd.DataFrame({
        "series_id": pd.Series([], dtype="object"),
        "series_name": pd.Series([], dtype="object"),
        "date": pd.Series([], dtype="datetime64[ns]"),
        "value": pd.Series([], dtype="float64"),
        "source": pd.Series([], dtype="object"),
    })


def parse_fred_observations(data: dict, series_id: str, series_name: str) -> pd.DataFrame:
    """
    Parse a raw FRED API response dict into a normalised DataFrame.

    FRED encodes missing values as the string "."; these are coerced to NaN.
    Extra FRED metadata fields (realtime_start, realtime_end, etc.) are excluded.

    Parameters
    ----------
    data        : full FRED response dict (must contain an 'observations' key)
    series_id   : technical series ID,  e.g. "UNRATE"
    series_name : human-readable config key, e.g. "UNRATE"

    Returns
    -------
    DataFrame with columns: series_id, series_name, date (datetime64), value (float64), source.
    Empty, with those columns and dtypes, when there are no observations.
    """
    if not data["observations"]:
        return empty_fact_frame()
    df = pd.DataFrame(data["observations"])[["date", "value"]]

    df["date"] = pd.to_datetime(df["date"])
    df["value"] = pd.to_numeric(df["value"], errors="coerce")  # "." becomes NaN

    df["series_id"] = series_id
    df["series_name"] = series_name
    df["source"] = "FRED"

    return df[["series_id", "series_name", "date", "value", "source"]]


def _bls_period_start(year: str, period: str) -> pd.Timestamp | None:
    """The first day of a BLS period, or None for a period that is not one
    month or one quarter.

    Months are M01 to M12 and quarters Q01 to Q04 (the Employment Cost
    Index). M13 is the annual average BLS adds to some monthly series and
    is skipped, as are other codes (semiannual S01 to S03, annual A01).
    """
    if len(period) != 3 or not period[1:].isdigit():
        return None
    number = int(period[1:])
    if period[0] == "M" and 1 <= number <= 12:
        return pd.Timestamp(year=int(year), month=number, day=1)
    if period[0] == "Q" and 1 <= number <= 4:
        return pd.Timestamp(year=int(year), month=3 * number - 2, day=1)
    return None


def parse_bls_batch(data: dict, series_map: dict) -> pd.DataFrame:
    """
    Parse a raw BLS API batch response dict into a normalised DataFrame.

    BLS returns observations most-recent-first; output is sorted oldest-first.
    The period field is combined with year to give the first day of the
    period: "M01" is 1 January, "Q02" is 1 April. Other periods (the M13
    annual average, semiannual or annual codes) are skipped.

    Parameters
    ----------
    data       : full BLS response dict (must contain Results.series)
    series_map : dict mapping human-readable name -> series_id (e.g. BLS_SERIES
                 from config), used to attach series_name to each row

    Returns
    -------
    DataFrame with columns: series_id, series_name, date (datetime64), value (float64), source
    Sorted oldest-first by date. Empty, with those columns and dtypes, when
    the batch has no monthly or quarterly observations.
    """
    id_to_name = {v: k for k, v in series_map.items()}

    frames = []
    for series in data["Results"]["series"]:
        series_id = series["seriesID"]
        rows = []
        for obs in series["data"]:
            start = _bls_period_start(obs["year"], obs["period"])
            if start is None:
                continue
            rows.append({
                "series_id": series_id,
                "series_name": id_to_name.get(series_id, series_id),
                "date": start,
                "value": pd.to_numeric(obs["value"], errors="coerce"),  # '-' or '.' become NaN
                "source": "BLS",
            })
        if rows:
            frames.append(pd.DataFrame(rows))

    if not frames:
        return empty_fact_frame()
    df = pd.concat(frames, ignore_index=True).sort_values("date").reset_index(drop=True)
    return df[["series_id", "series_name", "date", "value", "source"]]


def build_dim_series(
    fred_series: dict,
    bls_series: dict,
    ers_series: dict | None = None,
    frequencies: dict | None = None,
) -> pd.DataFrame:
    """
    Build a dimension table from the configured series mappings.

    Parameters
    ----------
    fred_series   : FRED_SERIES dict from config   (name -> series_id)
    bls_series    : BLS_SERIES dict from config    (name -> series_id)
    ers_series    : ERS_SERIES dict (optional)     (name -> series_id)
    frequencies   : SERIES_FREQUENCY from config   (series_id -> monthly,
                    quarterly or annual); a series it lacks gets None

    Returns
    -------
    DataFrame with columns: series_id, series_name, source, frequency
    One row per configured series (FRED, BLS, ERS).
    """
    frequency = frequencies or {}
    rows = [
        {"series_id": sid, "series_name": name, "source": source,
         "frequency": frequency.get(sid)}
        for source, catalog in (("FRED", fred_series), ("BLS", bls_series),
                                ("ERS", ers_series or {}))
        for name, sid in catalog.items()
    ]
    return pd.DataFrame(rows, columns=["series_id", "series_name", "source", "frequency"])


def combine_fact_tables(
    fred_frames: list,
    bls_frame: pd.DataFrame | None,
    extra_frames: list | None = None,
) -> pd.DataFrame:
    """
    Merge all per-series FRED DataFrames with the BLS batch DataFrame and any
    additional source DataFrames (e.g. ERS forecasts).

    Parameters
    ----------
    fred_frames  : list of DataFrames, one per FRED series (output of parse_fred_observations)
    bls_frame    : single DataFrame for all BLS series (output of parse_bls_batch),
                   or None when BLS was not fetched
    extra_frames : optional list of additional source DataFrames (e.g. ERS)

    Returns
    -------
    DataFrame with columns: series_id, series_name, date (datetime64), value (float64), source
    Sorted oldest-first by date.
    """
    columns = ["series_id", "series_name", "date", "value", "source"]
    all_frames = [
        f for f in fred_frames + [bls_frame] + (extra_frames or [])
        if f is not None and not f.empty
    ]
    if not all_frames:
        return pd.DataFrame(columns=columns)
    return (
        pd.concat(all_frames, ignore_index=True)
        .sort_values("date")
        .reset_index(drop=True)
    )


# ERS's long layout: the category sits in the deepest non-empty level
# column, each value is one (category, attribute) pair. Only two
# attributes carry an annual percent change for a calendar year: the
# published annual figure and the midpoint of the forecast interval.
# ERS has spelt the latter "Mid point of prediction interval" and
# "Midpoint of forecast interval".
_ERS_LEVEL_COLUMNS = ("Disaggregate", "Low-level", "Mid-level", "Aggregate", "Top-level")
_ERS_ANNUAL_ATTRIBUTE = re.compile(r"^Annual (\d{4})$", re.IGNORECASE)
_ERS_MIDPOINT_ATTRIBUTE = re.compile(
    r"^Mid ?point of (?:prediction|forecast) interval (\d{4})$", re.IGNORECASE,
)
_ERS_COLUMNS = ["series_id", "series_name", "date", "value", "source"]


def parse_ers_csv(data: dict, category_map: dict, start_year: int) -> pd.DataFrame:
    """
    Parse an ERS CPI Forecasts dict (rows stored as list of dicts) into a normalised DataFrame.

    Two layouts are read:

    - Long (what ERS publishes): hierarchy columns Top-level, Aggregate,
      Mid-level, Low-level, Disaggregate, then Attribute, Unit, Value. A
      row's category is its deepest non-empty level. "Annual YYYY" rows
      give the published change for a year and "Midpoint of forecast
      interval YYYY" rows the forecast; when both exist for a year the
      published figure wins. Bounds, monthly and average rows are skipped.
    - Wide: one row per Category and Year with the value in
      Forecast_Midpoint, Annual, Midpoint or the first other numeric column.

    Categories not in category_map are dropped. Each year becomes a date
    of January 1st. A file in neither layout, or a long file with no
    annual or midpoint attributes, raises ValueError naming what it held.

    Parameters
    ----------
    data         : dict with a 'rows' key: list of row dicts as produced by
                   fetch_ers_price_outlook
    category_map : dict mapping raw CSV category strings to series_id strings
                   (e.g. ERS_CATEGORY_MAP from config)
    start_year   : only include rows where Year >= start_year

    Returns
    -------
    DataFrame with columns: series_id, series_name, date (datetime64), value (float64), source
    Sorted oldest-first by date.
    """
    rows = data.get("rows", [])
    if not rows:
        return pd.DataFrame(columns=_ERS_COLUMNS)

    df = pd.DataFrame(rows)

    if {"Top-level", "Attribute", "Value"}.issubset(df.columns):
        df = _ers_long_to_category_year(df)
    elif not {"Year", "Category"}.issubset(df.columns):
        raise ValueError(
            "ERS price outlook layout not recognised: expected Top-level, "
            "Attribute and Value columns, or Category and Year; got "
            f"{sorted(map(str, df.columns))}"
        )

    return _ers_category_year_to_facts(df, category_map, start_year)


def _ers_long_to_category_year(df: pd.DataFrame) -> pd.DataFrame:
    """Reduce the long layout to one Category, Year, Annual row per pair."""
    levels = [c for c in _ERS_LEVEL_COLUMNS if c in df.columns]
    category = pd.Series(pd.NA, index=df.index, dtype="object")
    for col in reversed(levels):  # shallowest first, so deeper levels overwrite
        named = df[col].fillna("").astype(str).str.strip() != ""
        category = category.mask(named, df[col].astype(str).str.strip())

    attribute = df["Attribute"].fillna("").astype(str).str.strip()
    annual_year = attribute.str.extract(_ERS_ANNUAL_ATTRIBUTE, expand=False)
    midpoint_year = attribute.str.extract(_ERS_MIDPOINT_ATTRIBUTE, expand=False)

    out = pd.DataFrame({
        "Category": category,
        "Year": annual_year.fillna(midpoint_year),
        "Annual": df["Value"],
        # 0 for a published annual figure, 1 for a forecast midpoint
        "_rank": midpoint_year.notna().astype(int),
    })
    out = out.dropna(subset=["Category", "Year"])
    if out.empty:
        seen = sorted(set(attribute) - {""})[:10]
        raise ValueError(
            "ERS price outlook layout not recognised: no annual or "
            f"forecast-midpoint attributes found; attributes include {seen}"
        )
    out = out.sort_values("_rank", kind="stable")
    out = out.drop_duplicates(subset=["Category", "Year"], keep="first")
    return out.drop(columns="_rank")


def _ers_category_year_to_facts(
    df: pd.DataFrame, category_map: dict, start_year: int,
) -> pd.DataFrame:
    """Turn Category/Year rows with a value column into the long fact frame."""
    df = df.copy()
    df["Year"] = pd.to_numeric(df["Year"], errors="coerce")
    df = df[df["Year"] >= start_year].copy()

    value_col = None
    for preferred in ("Forecast_Midpoint", "Annual", "Midpoint"):
        if preferred in df.columns:
            value_col = preferred
            break
    if value_col is None:
        candidate_cols = [
            c for c in df.columns
            if c not in ("Year", "Category")
            and pd.to_numeric(df[c], errors="coerce").notna().any()
        ]
        value_col = candidate_cols[0] if candidate_cols else None

    if value_col is None:
        return pd.DataFrame(columns=_ERS_COLUMNS)

    df["series_id"] = df["Category"].map(category_map)
    df = df.dropna(subset=["series_id"])
    df["series_name"] = df["series_id"]
    df["date"] = pd.to_datetime(df["Year"].astype(int).astype(str) + "-01-01")
    df["value"] = pd.to_numeric(df[value_col], errors="coerce")
    df["source"] = "ERS"

    return (
        df[_ERS_COLUMNS]
        .sort_values("date")
        .reset_index(drop=True)
    )

