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
from src.config import BLS_SERIES, BLS_START_YEAR, FRED_SERIES


def _fred_payload(value: str = "5.0") -> dict:
    return {"observations": [
        {"date": "2024-01-01", "value": value},
        {"date": "2024-02-01", "value": value},
    ]}


_BLS_PAYLOAD = {
    "status": "REQUEST_SUCCEEDED",
    "Results": {"series": [{
        "seriesID": "CUUR0000SA0",
        "data": [
            {"year": "2024", "period": "M02", "value": "313.5"},
            {"year": "2024", "period": "M01", "value": "312.0"},
        ],
    }]},
}

_ERS_PAYLOAD = {"rows": [
    {"Category": "All food", "Year": "2025", "Forecast_Midpoint": "2.4"},
    {"Category": "Food at home", "Year": "2025", "Forecast_Midpoint": "2.0"},
]}


@pytest.fixture
def pipeline(db_engine):
    """Stub the three fetchers and point the pipeline at ``db_engine``."""
    with patch("src.main.fetch_fred_data", return_value=_fred_payload()) as fred, \
         patch("src.main.fetch_bls_data", return_value=_BLS_PAYLOAD) as bls, \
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
        "FRED": 2 * len(FRED_SERIES), "BLS": 2, "ERS": 2,
    }
    with pipeline["engine"].connect() as conn:
        summary = conn.execute(text(
            "SELECT COUNT(*) FROM public_analytics.mart_economic_summary"
        )).scalar()
    assert summary == len(FRED_SERIES) + 1 + 2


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
    assert _loaded_sources(pipeline["engine"]) == {"FRED": 2 * len(FRED_SERIES), "ERS": 2}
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
