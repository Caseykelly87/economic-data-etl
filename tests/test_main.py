"""Pipeline-level tests for src.main.run_pipeline.

Network fetches are stubbed; transforms, the upsert and the marts run
for real against an in-memory SQLite database, so the assertions are
about what ends up loaded, not about which mocks were called.
"""

import logging
from datetime import datetime
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import ArgumentError, OperationalError

from src import main
from src.config import (
    BLS_SERIES,
    BLS_START_YEAR,
    ERS_CATEGORY_MAP,
    ERS_SERIES,
    FRED_SERIES,
    SERIES_FREQUENCY,
)


def _fred_payload(value: str = "5.0") -> dict:
    return {"observations": [
        {"date": "2024-01-01", "value": value},
        {"date": "2024-02-01", "value": value},
    ]}


def _bls_series(series_id: str) -> dict:
    """Two observations in the series' own periods: months for a monthly
    series, quarters for a quarterly one."""
    periods = ("Q02", "Q01") if SERIES_FREQUENCY[series_id] == "quarterly" else ("M02", "M01")
    return {"seriesID": series_id, "data": [
        {"year": "2024", "period": periods[0], "value": "313.5"},
        {"year": "2024", "period": periods[1], "value": "312.0"},
    ]}


def _bls_payload(series_ids=None) -> dict:
    """A batch answer holding every configured series, or ``series_ids``."""
    ids = list(BLS_SERIES.values()) if series_ids is None else series_ids
    return {
        "status": "REQUEST_SUCCEEDED",
        "message": [],
        "Results": {"series": [_bls_series(sid) for sid in ids]},
    }


# One forecast row per configured category; two ERS spellings share a
# series id, so the first name for each id is used.
_ERS_CATEGORIES = {sid: name for name, sid in reversed(ERS_CATEGORY_MAP.items())}
_ERS_PAYLOAD = {"rows": [
    {"Category": name, "Year": "2025", "Forecast_Midpoint": "2.4"}
    for name in _ERS_CATEGORIES.values()
]}


@pytest.fixture
def pipeline(db_engine):
    """Stub the three fetchers and point the pipeline at ``db_engine``."""
    with patch("src.main.fetch_fred_data", return_value=_fred_payload()) as fred, \
         patch("src.main.fetch_bls_data", return_value=_bls_payload()) as bls, \
         patch("src.main.fetch_ers_price_outlook", return_value=_ERS_PAYLOAD) as ers, \
         patch("src.main.create_engine", return_value=db_engine), \
         patch("src.main.bootstrap_paths"):
        yield {"fred": fred, "bls": bls, "ers": ers, "engine": db_engine}


def _loaded_sources(engine) -> dict[str, int]:
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT source, COUNT(*) FROM raw.fact_economic_observations GROUP BY source"
        )).fetchall()
    return {source: count for source, count in rows}


def _loaded_series(engine) -> set[str]:
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT DISTINCT series_id FROM raw.fact_economic_observations"
        )).fetchall()
    return {r[0] for r in rows}


# ==========================================================
# Success
# ==========================================================

def test_all_sources_load_and_the_run_exits_cleanly(pipeline):
    main.run_pipeline()

    assert _loaded_sources(pipeline["engine"]) == {
        "FRED": 2 * len(FRED_SERIES), "BLS": 2 * len(BLS_SERIES), "ERS": len(ERS_SERIES),
    }
    with pipeline["engine"].connect() as conn:
        summary = conn.execute(text(
            "SELECT COUNT(*) FROM public_analytics.mart_economic_summary"
        )).scalar()
    assert summary == len(FRED_SERIES) + len(BLS_SERIES) + len(ERS_SERIES)


def test_bls_end_year_is_the_chicago_year(pipeline, new_year_0300_utc):
    """At 03:00 UTC on 1 January it is still last year in Chicago."""
    main.run_pipeline()
    pipeline["bls"].assert_called_once_with(BLS_SERIES, BLS_START_YEAR, 2025)


def test_bls_is_asked_for_the_configured_year_range(pipeline):
    main.run_pipeline()
    pipeline["bls"].assert_called_once_with(
        BLS_SERIES, BLS_START_YEAR, datetime.now().year,
    )


def test_fred_watermark_comes_from_the_loaded_data(pipeline):
    """First run: nothing loaded, so no watermark. Second run: each
    series is fetched from the latest date the first run loaded."""
    main.run_pipeline()
    first_starts = {c.kwargs["observation_start"] for c in pipeline["fred"].call_args_list}
    assert first_starts == {None}

    pipeline["fred"].reset_mock()
    main.run_pipeline()
    second_starts = {c.kwargs["observation_start"] for c in pipeline["fred"].call_args_list}
    assert second_starts == {"2024-02-01"}


# ==========================================================
# One source failing
# ==========================================================

def test_one_failing_fred_series_still_loads_everything_else_then_exits_1(
    pipeline, caplog,
):
    failing_id = FRED_SERIES["UNRATE"]

    def fetch(series_id, observation_start=None):
        if series_id == failing_id:
            raise RuntimeError("FRED 503")
        return _fred_payload()

    pipeline["fred"].side_effect = fetch

    with caplog.at_level(logging.ERROR):
        with pytest.raises(SystemExit) as excinfo:
            main.run_pipeline()

    assert excinfo.value.code == 1
    loaded = _loaded_series(pipeline["engine"])
    assert failing_id not in loaded
    assert set(FRED_SERIES.values()) - {failing_id} <= loaded
    assert "CUUR0000SA0" in loaded              # BLS still ran
    assert "ERS_FORECAST_ALL_FOOD" in loaded    # ERS still ran
    assert "FRED UNRATE (UNRATE)" in caplog.text
    assert "1 failed source" in caplog.text


def test_bls_failure_still_loads_fred_and_ers_then_exits_1(pipeline, caplog):
    pipeline["bls"].side_effect = RuntimeError("BLS API Error")

    with caplog.at_level(logging.ERROR):
        with pytest.raises(SystemExit) as excinfo:
            main.run_pipeline()

    assert excinfo.value.code == 1
    assert _loaded_sources(pipeline["engine"]) == {
        "FRED": 2 * len(FRED_SERIES), "ERS": len(ERS_SERIES),
    }
    assert "BLS batch" in caplog.text


def test_ers_parsing_to_zero_rows_counts_as_a_failure(pipeline, caplog):
    """A readable file with none of the configured categories (renamed
    upstream, say) must not pass as a successful run."""
    pipeline["ers"].return_value = {"rows": [
        {"Category": "Renamed category", "Year": "2025", "Forecast_Midpoint": "2.4"},
    ]}

    with caplog.at_level(logging.ERROR):
        with pytest.raises(SystemExit) as excinfo:
            main.run_pipeline()

    assert excinfo.value.code == 1
    assert "ERS" not in _loaded_sources(pipeline["engine"])
    assert "zero rows" in caplog.text


def test_ers_unrecognised_layout_fails_with_the_layout_error(pipeline, caplog):
    """A layout change upstream is reported as such, with the columns the
    file held, and the other sources still load."""
    pipeline["ers"].return_value = {"rows": [{"Unexpected": "layout"}]}

    with caplog.at_level(logging.ERROR):
        with pytest.raises(SystemExit) as excinfo:
            main.run_pipeline()

    assert excinfo.value.code == 1
    assert "ERS" not in _loaded_sources(pipeline["engine"])
    assert "FRED" in _loaded_sources(pipeline["engine"])
    assert "layout not recognised" in caplog.text
    assert "Unexpected" in caplog.text


def test_every_source_failing_loads_nothing_and_exits_1(pipeline):
    pipeline["fred"].side_effect = RuntimeError("down")
    pipeline["bls"].side_effect = RuntimeError("down")
    pipeline["ers"].side_effect = RuntimeError("down")

    with pytest.raises(SystemExit) as excinfo:
        main.run_pipeline()

    assert excinfo.value.code == 1
    assert _loaded_sources(pipeline["engine"]) == {}


# ==========================================================
# Configured series that load nothing
# ==========================================================

WAGE_INDEX = BLS_SERIES["WAGE_INDEX"]


def test_the_quarterly_wage_index_loads_dated_at_its_quarters(pipeline):
    main.run_pipeline()
    with pipeline["engine"].connect() as conn:
        dates = conn.execute(text(
            "SELECT date FROM raw.fact_economic_observations "
            "WHERE series_id = :sid ORDER BY date"
        ), {"sid": WAGE_INDEX}).scalars().all()
        frequency = conn.execute(text(
            "SELECT frequency FROM raw.dim_series WHERE series_id = :sid"
        ), {"sid": WAGE_INDEX}).scalar_one()
    assert dates == ["2024-01-01", "2024-04-01"]
    assert frequency == "quarterly"


def test_a_series_that_yields_no_rows_is_reported_and_fails_the_run(pipeline, caplog):
    """BLS answers for the series, but with no period the parser keeps.
    The rest loads; the run summary names the series and the exit code
    is 1, so the loss is not silent."""
    payload = _bls_payload()
    for series in payload["Results"]["series"]:
        if series["seriesID"] == WAGE_INDEX:
            series["data"] = [{"year": "2024", "period": "S01", "value": "1"}]
    pipeline["bls"].return_value = payload

    with caplog.at_level(logging.WARNING):
        with pytest.raises(SystemExit) as excinfo:
            main.run_pipeline()

    assert excinfo.value.code == 1
    assert WAGE_INDEX not in _loaded_series(pipeline["engine"])
    assert BLS_SERIES["CPI_URBAN"] in _loaded_series(pipeline["engine"])
    summary = [r for r in caplog.records if getattr(r, "stage", None) == "summary"]
    assert summary and WAGE_INDEX in summary[-1].empty_series
    assert summary[-1].levelno == logging.WARNING


def test_an_empty_series_that_is_explicitly_allowed_does_not_fail_the_run(pipeline, caplog):
    payload = _bls_payload()
    for series in payload["Results"]["series"]:
        if series["seriesID"] == WAGE_INDEX:
            series["data"] = []
    pipeline["bls"].return_value = payload

    with caplog.at_level(logging.WARNING):
        main.run_pipeline(allow_empty={WAGE_INDEX})

    summary = [r for r in caplog.records if getattr(r, "stage", None) == "summary"]
    assert summary[-1].empty_series == [WAGE_INDEX]
    assert summary[-1].allowed_empty == [WAGE_INDEX]


def test_the_command_line_names_the_series_allowed_to_be_empty(pipeline):
    pipeline["bls"].return_value = _bls_payload(
        [sid for sid in BLS_SERIES.values() if sid != WAGE_INDEX]
    )
    with pytest.raises(SystemExit) as excinfo:
        main.main(["--allow-empty-series", WAGE_INDEX])
    # Missing from the batch answer is a partial failure, not an empty
    # series, so allowing the series empty does not excuse it.
    assert excinfo.value.code == 1


def test_a_series_missing_from_the_bls_answer_marks_bls_degraded(pipeline, caplog):
    """BLS can answer REQUEST_SUCCEEDED for part of a batch. The series it
    returned still load; the missing one is named and the run exits 1."""
    returned = [sid for sid in BLS_SERIES.values() if sid != WAGE_INDEX]
    payload = _bls_payload(returned)
    payload["message"] = [f"Series does not exist for Series {WAGE_INDEX}"]
    pipeline["bls"].return_value = payload

    with caplog.at_level(logging.WARNING):
        with pytest.raises(SystemExit) as excinfo:
            main.run_pipeline()

    assert excinfo.value.code == 1
    assert set(returned) <= _loaded_series(pipeline["engine"])
    summary = [r for r in caplog.records if getattr(r, "stage", None) == "summary"][-1]
    assert summary.source_status["BLS"] == "degraded"
    assert summary.source_status["FRED"] == "ok"
    assert any(WAGE_INDEX in label for label in summary.failed_sources)
    assert "Series does not exist" in caplog.text


def test_main_with_no_arguments_allows_nothing_empty(pipeline):
    main.main([])


# ==========================================================
# Database failures
# ==========================================================

def test_unreachable_database_exits_1_before_any_fetch(pipeline, caplog):
    with patch("src.main.ensure_tables_exist", side_effect=Exception("DB unavailable")):
        with caplog.at_level(logging.ERROR):
            with pytest.raises(SystemExit) as excinfo:
                main.run_pipeline()

    assert excinfo.value.code == 1
    assert "Pipeline failed during startup" in caplog.text
    pipeline["fred"].assert_not_called()


def test_load_error_exits_1(pipeline, caplog):
    with patch("src.main.upsert_observations", side_effect=Exception("disk full")):
        with caplog.at_level(logging.ERROR):
            with pytest.raises(SystemExit) as excinfo:
                main.run_pipeline()

    assert excinfo.value.code == 1
    assert "Pipeline failed during load" in caplog.text


def _row_count(engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()


def test_a_mart_build_failure_keeps_the_new_rows_out_of_raw(pipeline, caplog):
    """The observation upsert, the dimension upsert and the mart rebuild
    are one transaction: when the marts fail, raw keeps what it had, so the
    marts never sit behind newer raw rows."""
    with patch("src.main.build_marts", side_effect=RuntimeError("mart build failed")):
        with caplog.at_level(logging.ERROR):
            with pytest.raises(SystemExit) as excinfo:
                main.run_pipeline()

    assert excinfo.value.code == 1
    assert "Pipeline failed during load" in caplog.text
    assert _row_count(pipeline["engine"], "raw.fact_economic_observations") == 0
    assert _row_count(pipeline["engine"], "raw.dim_series") == 0


def test_a_mart_build_failure_keeps_the_previous_load_and_marts(pipeline):
    main.run_pipeline()
    engine = pipeline["engine"]
    loaded = _row_count(engine, "raw.fact_economic_observations")
    summary = _row_count(engine, "public_analytics.mart_economic_summary")
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM raw.fact_economic_observations WHERE source = 'FRED'"))
    without_fred = _row_count(engine, "raw.fact_economic_observations")

    with patch("src.main.build_marts", side_effect=RuntimeError("mart build failed")):
        with pytest.raises(SystemExit):
            main.run_pipeline()

    assert without_fred < loaded
    assert _row_count(engine, "raw.fact_economic_observations") == without_fred
    assert _row_count(engine, "public_analytics.mart_economic_summary") == summary


_HOST = "db-host.internal.example"
_PASSWORD = "hunter2-db-password"
_DRIVER_TEXT = (
    f'connection to server at "{_HOST}", port 5432 failed: '
    f'FATAL:  password authentication failed for user "ks" ({_PASSWORD})'
)


def _assert_no_credentials(caplog):
    for record in caplog.records:
        for leaked in (_HOST, _PASSWORD, "SELECT"):
            assert leaked not in record.getMessage()
            assert leaked not in str(record.__dict__)


def test_database_error_at_startup_is_logged_without_host_or_password(pipeline, caplog):
    failure = OperationalError("SELECT 1", {}, Exception(_DRIVER_TEXT))
    with patch("src.main.ensure_tables_exist", side_effect=failure):
        with caplog.at_level(logging.DEBUG):
            with pytest.raises(SystemExit):
                main.run_pipeline()

    _assert_no_credentials(caplog)
    failed = [r for r in caplog.records if getattr(r, "status", None) == "failed"]
    assert [r.error_type for r in failed] == ["OperationalError"]
    assert failed[0].error == "OperationalError (Exception)"


def test_unparseable_database_url_is_logged_without_the_url(pipeline, caplog):
    failure = ArgumentError(f"Could not parse URL from string 'postgresql://ks:{_PASSWORD}@{_HOST}/db'")
    with patch("src.main.create_engine", side_effect=failure):
        with caplog.at_level(logging.DEBUG):
            with pytest.raises(SystemExit):
                main.run_pipeline()

    _assert_no_credentials(caplog)


def test_database_error_during_load_is_logged_without_host_or_password(pipeline, caplog):
    failure = OperationalError("INSERT INTO raw.x VALUES (1)", {}, Exception(_DRIVER_TEXT))
    with patch("src.main.upsert_observations", side_effect=failure):
        with caplog.at_level(logging.DEBUG):
            with pytest.raises(SystemExit):
                main.run_pipeline()

    _assert_no_credentials(caplog)


def test_a_failed_source_is_logged_with_a_bounded_error(pipeline, caplog):
    pipeline["bls"].side_effect = RuntimeError("x" * 2000)
    with caplog.at_level(logging.ERROR):
        with pytest.raises(SystemExit):
            main.run_pipeline()

    failed = [r for r in caplog.records if getattr(r, "series", None) == "batch"]
    assert len(failed) == 1
    assert failed[0].error.startswith("RuntimeError: xxx")
    assert len(failed[0].error) <= 500


def test_marts_reflect_the_upserted_rows(pipeline):
    """build_marts reads raw after the upsert, so the inflation mart holds
    the BLS headline CPI rows loaded in the same run."""
    main.run_pipeline()
    with pipeline["engine"].connect() as conn:
        df = pd.read_sql(
            "SELECT series_id, value FROM public_analytics.mart_inflation "
            "WHERE series_id = 'CUUR0000SA0' ORDER BY observation_date",
            conn,
        )
    assert df["value"].tolist() == [312.0, 313.5]
