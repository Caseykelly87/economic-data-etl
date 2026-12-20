import json
import os
from datetime import datetime
from unittest.mock import MagicMock

import pytest
import requests

from src import extract

# ==========================================================
# Hashing Tests
# ==========================================================

def test_compute_hash_key_order_independent():
    """sort_keys=True means insertion order must not affect the hash."""
    assert extract.compute_hash({"b": 2, "a": 1}) == extract.compute_hash({"a": 1, "b": 2})


# ==========================================================
# Metadata Tests
# ==========================================================

def test_metadata_save_and_load(temp_dirs):
    test_metadata = {"last_hash": "abc123", "last_observation_date": "2024-01-01"}
    extract.save_metadata("FRED", "TEST", test_metadata)
    assert extract.load_metadata("FRED", "TEST") == test_metadata


def test_load_metadata_nonexistent(temp_dirs):
    assert extract.load_metadata("FRED", "DOES_NOT_EXIST") == {}


def test_a_half_written_metadata_file_reads_as_empty(temp_dirs, caplog):
    """A file cut off mid-write must not fail the series on every run."""
    _, metadata_dir = temp_dirs
    (metadata_dir / "FRED_TEST_metadata.json").write_text("{", encoding="utf-8")
    with caplog.at_level("WARNING"):
        assert extract.load_metadata("FRED", "TEST") == {}
    assert "FRED_TEST_metadata.json" in caplog.text


def test_a_failed_metadata_write_keeps_the_previous_file(temp_dirs):
    _, metadata_dir = temp_dirs
    extract.save_metadata("FRED", "TEST", {"last_hash": "abc123"})
    with pytest.raises(TypeError):
        extract.save_metadata("FRED", "TEST", {"last_hash": "def456", "bad": object()})
    assert extract.load_metadata("FRED", "TEST") == {"last_hash": "abc123"}
    assert sorted(p.name for p in metadata_dir.iterdir()) == ["FRED_TEST_metadata.json"]


def test_metadata_file_naming(temp_dirs):
    """Metadata filename must follow the <source>_<id>_metadata.json convention."""
    _, metadata_dir = temp_dirs
    extract.save_metadata("BLS", "SERIES1", {"key": "value"})
    assert (metadata_dir / "BLS_SERIES1_metadata.json").exists()


# ==========================================================
# Storage Path Tests
# ==========================================================

def test_get_storage_path_format(temp_dirs):
    """Storage path must live in DATA_RAW_DIR and follow naming convention."""
    raw_dir, _ = temp_dirs
    path = extract.get_storage_path("FRED", "UNRATE")

    assert path.parent == raw_dir
    assert path.name.startswith("FRED_UNRATE_")
    assert path.name.endswith(".json")

    # Validate embedded date is a real date in YYYY_MM_DD format
    date_str = path.stem.replace("FRED_UNRATE_", "")
    datetime.strptime(date_str, "%Y_%m_%d")  # raises ValueError if format is wrong


def test_snapshot_name_uses_the_chicago_date(temp_dirs, new_year_0300_utc):
    """The macro side dates its files as the grocery side dates its loads:
    in America/Chicago, whatever the runner's local clock is."""
    path = extract.get_storage_path("FRED", "UNRATE")
    assert path.name == "FRED_UNRATE_2025_12_31.json"


@pytest.mark.parametrize("source", ["FRED", "BLS", "ERS"])
def test_metadata_time_is_the_chicago_time_with_its_offset(
    source, temp_dirs, new_year_0300_utc, mock_fred_response, mock_bls_response, monkeypatch,
):
    _, metadata_dir = temp_dirs
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")
    monkeypatch.setattr(extract, "BLS_API_KEY", "fake_key")
    monkeypatch.setattr(extract, "get_dynamic_ers_url", lambda: "https://fake.url/test.csv")
    answer = MagicMock()
    answer.return_value.json.return_value = (
        mock_fred_response if source == "FRED" else mock_bls_response
    )
    answer.return_value.text = "Category,Year,Forecast_Midpoint\nAll food,2024,2.1\n"
    monkeypatch.setattr("requests.get", answer)
    monkeypatch.setattr("requests.post", answer)

    if source == "FRED":
        extract.fetch_fred_data("TEST_SERIES")
    elif source == "BLS":
        extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)
    else:
        extract.fetch_ers_price_outlook()

    files = sorted(metadata_dir.glob(f"{source}_*_metadata.json"))
    assert len(files) == 1
    stamp = json.loads(files[0].read_text(encoding="utf-8"))["last_updated"]
    assert stamp == "2025-12-31T21:00:00-06:00"


# ==========================================================
# Retry Decorator Tests
# ==========================================================

def test_fetch_with_retry_succeeds_after_failures(monkeypatch):
    """Decorator should retry on RequestException and return on eventual success."""
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)

    call_count = 0

    @extract.fetch_with_retry
    def flaky():
        nonlocal call_count
        call_count += 1
        if call_count < 3:
            raise requests.exceptions.ConnectionError("transient")
        return "ok"

    assert flaky() == "ok"
    assert call_count == 3


def test_fetch_with_retry_raises_after_max_attempts(monkeypatch):
    """After 3 failed attempts the original exception must propagate."""
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)

    @extract.fetch_with_retry
    def always_fails():
        raise requests.exceptions.ConnectionError("always down")

    with pytest.raises(requests.exceptions.ConnectionError):
        always_fails()


def test_fetch_with_retry_non_network_error_not_retried():
    """ValueError (config/logic error) must propagate immediately without retry."""
    call_count = 0

    @extract.fetch_with_retry
    def config_error():
        nonlocal call_count
        call_count += 1
        raise ValueError("bad config")

    with pytest.raises(ValueError):
        config_error()

    assert call_count == 1, "Should not retry on non-network errors"


def test_fetch_with_retry_fast_fails_on_4xx(monkeypatch):
    """4xx HTTP errors must propagate immediately without retry.

    Business-correctness: client errors (bad credentials, malformed
    requests, missing endpoints) will not succeed on retry; retrying
    just wastes time and adds upstream load.
    """
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)

    call_count = 0
    response = MagicMock()
    response.status_code = 401

    @extract.fetch_with_retry
    def unauthorized():
        nonlocal call_count
        call_count += 1
        err = requests.exceptions.HTTPError("401 Unauthorized")
        err.response = response
        raise err

    with pytest.raises(requests.exceptions.HTTPError):
        unauthorized()

    assert call_count == 1, "4xx must not be retried"


def test_fetch_with_retry_applies_jitter_to_backoff(monkeypatch):
    """Backoff sleep must equal 2**attempt + the jittered offset on each retry.

    Business-correctness: asserts the jitter term is actually summed into
    the sleep duration, not just that sleep was called. Guards the backoff
    formula itself (defensive hygiene against retry-storm pile-up if this
    code is ever used in parallel), not concurrency that this single-
    threaded pipeline does not have.
    """
    sleep_calls = []
    monkeypatch.setattr(extract.time, "sleep", lambda s: sleep_calls.append(s))
    # Deterministic jitter sequence: 0.25 for attempt 0, 0.75 for attempt 1.
    jitter_values = iter([0.25, 0.75])
    monkeypatch.setattr(extract.random, "uniform", lambda a, b: next(jitter_values))

    call_count = 0

    @extract.fetch_with_retry
    def flaky():
        nonlocal call_count
        call_count += 1
        if call_count < 3:
            raise requests.exceptions.ConnectionError("transient")
        return "ok"

    assert flaky() == "ok"
    assert sleep_calls == [1 + 0.25, 2 + 0.75]


def test_fetch_with_retry_retries_on_5xx(monkeypatch):
    """5xx HTTP errors must be retried like other transient failures."""
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)

    call_count = 0
    response = MagicMock()
    response.status_code = 503

    @extract.fetch_with_retry
    def flaky_5xx():
        nonlocal call_count
        call_count += 1
        if call_count < 3:
            err = requests.exceptions.HTTPError("503 Service Unavailable")
            err.response = response
            raise err
        return "ok"

    assert flaky_5xx() == "ok"
    assert call_count == 3


@pytest.mark.parametrize("status", [408, 429])
def test_fetch_with_retry_retries_a_timeout_or_rate_limit(monkeypatch, status):
    """408 (request timeout) and 429 (too many requests) are 4xx codes that
    say "try again later", unlike the other client errors."""
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)
    calls = []
    response = requests.Response()
    response.status_code = status

    @extract.fetch_with_retry
    def limited():
        calls.append(1)
        if len(calls) < 3:
            raise requests.exceptions.HTTPError(f"{status} Client Error", response=response)
        return "ok"

    assert limited() == "ok"
    assert len(calls) == 3


def test_a_rate_limit_waits_at_least_as_long_as_the_server_asks(monkeypatch):
    sleeps = []
    monkeypatch.setattr(extract.time, "sleep", sleeps.append)
    monkeypatch.setattr(extract.random, "uniform", lambda a, b: 0.0)
    response = requests.Response()
    response.status_code = 429
    response.headers["Retry-After"] = "7"
    calls = []

    @extract.fetch_with_retry
    def limited():
        calls.append(1)
        if len(calls) < 2:
            raise requests.exceptions.HTTPError("429 Too Many Requests", response=response)
        return "ok"

    assert limited() == "ok"
    assert sleeps == [7]


# ==========================================================
# FRED Extraction Tests
# ==========================================================

def test_fred_first_run_writes_file(temp_dirs, mock_fred_response, monkeypatch):
    raw_dir, metadata_dir = temp_dirs
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")

    mock_get = MagicMock()
    mock_get.return_value.json.return_value = mock_fred_response
    monkeypatch.setattr("requests.get", mock_get)

    extract.fetch_fred_data("TEST_SERIES")

    assert len(list(raw_dir.glob("FRED_TEST_SERIES_*.json"))) == 1
    assert (metadata_dir / "FRED_TEST_SERIES_metadata.json").exists()


def test_fred_no_change_skips_write(temp_dirs, mock_fred_response, monkeypatch):
    """An unchanged series is fetched again but neither its snapshot nor
    its metadata is rewritten. The files are backdated first, so any
    write in the second call moves the modification time."""
    raw_dir, metadata_dir = temp_dirs
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")

    mock_get = MagicMock()
    mock_get.return_value.json.return_value = mock_fred_response
    monkeypatch.setattr("requests.get", mock_get)

    extract.fetch_fred_data("TEST_SERIES")
    (snapshot,) = raw_dir.glob("FRED_TEST_SERIES_*.json")
    metadata = metadata_dir / "FRED_TEST_SERIES_metadata.json"
    backdated = 1_000_000_000_000_000_000  # ns since the epoch, in 2001
    for path in (snapshot, metadata):
        os.utime(path, ns=(backdated, backdated))
    snapshot_before = snapshot.read_bytes()
    metadata_before = metadata.read_bytes()

    returned = extract.fetch_fred_data("TEST_SERIES")

    assert mock_get.call_count == 2  # the data was fetched, then found unchanged
    assert returned == mock_fred_response
    assert snapshot.stat().st_mtime_ns == backdated
    assert metadata.stat().st_mtime_ns == backdated
    assert snapshot.read_bytes() == snapshot_before
    assert metadata.read_bytes() == metadata_before


def test_fred_change_creates_new_snapshot(temp_dirs, monkeypatch):
    raw_dir, _ = temp_dirs
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")

    response_v1 = {"observations": [{"date": "2024-01-01", "value": "5.0"}]}
    response_v2 = {
        "observations": [
            {"date": "2024-01-01", "value": "5.0"},
            {"date": "2024-02-01", "value": "5.2"},
        ]
    }

    mock_get = MagicMock()
    monkeypatch.setattr("requests.get", mock_get)

    mock_get.return_value.json.return_value = response_v1
    extract.fetch_fred_data("TEST_SERIES")

    mock_get.return_value.json.return_value = response_v2
    extract.fetch_fred_data("TEST_SERIES")

    files = list(raw_dir.glob("FRED_TEST_SERIES_*.json"))
    assert len(files) == 1  # Same-day overwrite, not a new file
    assert len(json.loads(files[0].read_text())["observations"]) == 2


def test_fred_no_api_key_raises(monkeypatch):
    """Missing FRED key must raise ValueError immediately, not after retries."""
    monkeypatch.setattr(extract, "FRED_API_KEY", None)

    with pytest.raises(ValueError, match="FRED_API_KEY not set"):
        extract.fetch_fred_data("TEST_SERIES")


def test_fred_http_error_raises(temp_dirs, monkeypatch):
    """An HTTP error from the FRED API must eventually propagate."""
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)

    mock_get = MagicMock()
    mock_get.return_value.raise_for_status.side_effect = requests.exceptions.HTTPError("503")
    monkeypatch.setattr("requests.get", mock_get)

    with pytest.raises(requests.exceptions.HTTPError):
        extract.fetch_fred_data("TEST_SERIES")


_SECRET = "s3cr3t-fred-key-value"
_URL_WITH_KEY = (
    "https://api.stlouisfed.org/fred/series/observations"
    f"?series_id=UNRATE&api_key={_SECRET}&file_type=json"
)


@pytest.mark.parametrize("failure", [
    requests.exceptions.HTTPError(f"500 Server Error: x for url: {_URL_WITH_KEY}"),
    requests.exceptions.HTTPError(f"400 Client Error: x for url: {_URL_WITH_KEY}"),
    requests.exceptions.ConnectionError(
        f"HTTPSConnectionPool: Max retries exceeded with url: {_URL_WITH_KEY}"
    ),
])
def test_fred_key_never_reaches_logs_or_the_raised_error(
    temp_dirs, monkeypatch, caplog, failure,
):
    """requests puts the full URL, query string and api_key included, in
    its error text. Neither the log records nor the error that reaches
    the pipeline may carry the key."""
    monkeypatch.setattr(extract, "FRED_API_KEY", _SECRET)
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)
    if isinstance(failure, requests.exceptions.HTTPError):
        status = 400 if "400" in str(failure) else 500
        failure.response = MagicMock(status_code=status)
    mock_get = MagicMock(side_effect=failure)
    monkeypatch.setattr("requests.get", mock_get)

    with caplog.at_level("DEBUG"):
        with pytest.raises(type(failure)) as excinfo:
            extract.fetch_fred_data("UNRATE")

    assert _SECRET not in str(excinfo.value)
    assert "api_key=REDACTED" in str(excinfo.value)
    for record in caplog.records:
        assert _SECRET not in record.getMessage()
        assert _SECRET not in str(record.__dict__)


def test_redact_secrets_masks_query_keys_and_known_values(monkeypatch):
    monkeypatch.setattr(extract, "BLS_API_KEY", "bls-value-123")
    text = "url?api_key=abc&registrationkey=def body bls-value-123"
    assert extract.redact_secrets(text) == (
        "url?api_key=REDACTED&registrationkey=REDACTED body REDACTED"
    )


def test_fred_malformed_response_raises(temp_dirs, monkeypatch):
    """A FRED response without 'observations' must raise ValueError immediately."""
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")

    mock_get = MagicMock()
    mock_get.return_value.json.return_value = {"error": "unknown series"}
    monkeypatch.setattr("requests.get", mock_get)

    with pytest.raises(ValueError, match="Malformed FRED response"):
        extract.fetch_fred_data("TEST_SERIES")


def test_fred_sends_the_watermark_it_is_given(temp_dirs, mock_fred_response, monkeypatch):
    """The caller's watermark (latest loaded date) becomes observation_start."""
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")
    mock_get = MagicMock()
    mock_get.return_value.json.return_value = mock_fred_response
    monkeypatch.setattr("requests.get", mock_get)

    extract.fetch_fred_data("TEST_SERIES", observation_start="2024-01-01")

    sent_params = mock_get.call_args.kwargs["params"]
    assert sent_params.get("observation_start") == "2024-01-01"


def test_fred_without_watermark_fetches_full_history_even_with_old_metadata(
    temp_dirs, mock_fred_response, monkeypatch,
):
    """A local metadata file from an earlier run must not narrow the fetch:
    pointed at an empty database, the pipeline passes no watermark and
    FRED must be asked for the whole series."""
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")
    extract.save_metadata("FRED", "TEST_SERIES", {
        "last_observation_date": "2026-04-01",
        "last_hash": "stale",
    })
    mock_get = MagicMock()
    mock_get.return_value.json.return_value = mock_fred_response
    monkeypatch.setattr("requests.get", mock_get)

    extract.fetch_fred_data("TEST_SERIES")

    assert "observation_start" not in mock_get.call_args.kwargs["params"]


def test_fred_vintage_only_change_does_not_write_a_new_snapshot(temp_dirs, monkeypatch):
    """Same dates and values with a new realtime_start is not new data."""
    raw_dir, _ = temp_dirs
    monkeypatch.setattr(extract, "FRED_API_KEY", "fake_key")
    first = {"observations": [
        {"date": "2026-02-01", "value": "4.4", "realtime_start": "2026-03-06",
         "realtime_end": "2026-03-06"},
    ]}
    second = {"observations": [
        {"date": "2026-02-01", "value": "4.4", "realtime_start": "2026-03-17",
         "realtime_end": "2026-03-17"},
    ]}
    mock_get = MagicMock()
    monkeypatch.setattr("requests.get", mock_get)

    mock_get.return_value.json.return_value = first
    extract.fetch_fred_data("TEST_SERIES")
    snapshot = next(raw_dir.glob("FRED_TEST_SERIES_*.json"))
    snapshot.write_text("marker", encoding="utf-8")

    mock_get.return_value.json.return_value = second
    extract.fetch_fred_data("TEST_SERIES")
    assert snapshot.read_text(encoding="utf-8") == "marker"


# ==========================================================
# BLS Extraction Tests
# ==========================================================

def test_bls_first_run_writes_file(temp_dirs, mock_bls_response, monkeypatch):
    raw_dir, _ = temp_dirs
    monkeypatch.setattr(extract, "BLS_API_KEY", "fake_key")

    mock_post = MagicMock()
    mock_post.return_value.json.return_value = mock_bls_response
    monkeypatch.setattr("requests.post", mock_post)

    extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)

    assert len(list(raw_dir.glob("BLS_batch_pull_*.json"))) == 1


def test_bls_no_change_skips_write(temp_dirs, mock_bls_response, monkeypatch):
    raw_dir, _ = temp_dirs
    monkeypatch.setattr(extract, "BLS_API_KEY", "fake_key")

    mock_post = MagicMock()
    mock_post.return_value.json.return_value = mock_bls_response
    monkeypatch.setattr("requests.post", mock_post)

    extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)
    extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)

    assert len(list(raw_dir.glob("BLS_batch_pull_*.json"))) == 1


def test_bls_change_creates_new_snapshot(temp_dirs, monkeypatch):
    """Updated BLS data should overwrite the same-day file and store the new content."""
    raw_dir, _ = temp_dirs
    monkeypatch.setattr(extract, "BLS_API_KEY", "fake_key")

    response_v1 = {
        "status": "REQUEST_SUCCEEDED",
        "Results": {
            "series": [
                {"seriesID": "TEST123", "data": [{"year": "2024", "period": "M01", "value": "100"}]}
            ]
        },
    }
    response_v2 = {
        "status": "REQUEST_SUCCEEDED",
        "Results": {
            "series": [
                {"seriesID": "TEST123", "data": [{"year": "2024", "period": "M02", "value": "101"}]}
            ]
        },
    }

    mock_post = MagicMock()
    monkeypatch.setattr("requests.post", mock_post)

    mock_post.return_value.json.return_value = response_v1
    extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)

    mock_post.return_value.json.return_value = response_v2
    extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)

    files = list(raw_dir.glob("BLS_batch_pull_*.json"))
    assert len(files) == 1

    with open(files[0]) as f:
        assert json.load(f) == response_v2


def test_bls_no_api_key_raises(monkeypatch):
    """Missing BLS key must raise ValueError immediately, not after retries."""
    monkeypatch.setattr(extract, "BLS_API_KEY", None)

    with pytest.raises(ValueError, match="BLS_API_KEY not set"):
        extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)


def test_bls_api_error_status_raises(temp_dirs, monkeypatch):
    """A REQUEST_FAILED status from the BLS API must raise RuntimeError."""
    monkeypatch.setattr(extract, "BLS_API_KEY", "fake_key")

    mock_post = MagicMock()
    mock_post.return_value.json.return_value = {
        "status": "REQUEST_FAILED",
        "message": ["Invalid series ID"],
    }
    monkeypatch.setattr("requests.post", mock_post)

    with pytest.raises(RuntimeError, match="BLS API Error"):
        extract.fetch_bls_data({"TEST": "INVALID"}, 2024, 2024)


def test_bls_http_error_raises(temp_dirs, monkeypatch):
    """An HTTP error from the BLS API must eventually propagate."""
    monkeypatch.setattr(extract, "BLS_API_KEY", "fake_key")
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)

    mock_post = MagicMock()
    mock_post.return_value.raise_for_status.side_effect = requests.exceptions.HTTPError("500")
    monkeypatch.setattr("requests.post", mock_post)

    with pytest.raises(requests.exceptions.HTTPError):
        extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)


_BLS_SECRET = "s3cr3t-bls-key-value"


@pytest.mark.parametrize("failure", [
    requests.exceptions.HTTPError(f"500 Server Error: body registrationkey={_BLS_SECRET}"),
    requests.exceptions.HTTPError(f"400 Client Error: key {_BLS_SECRET} rejected"),
    requests.exceptions.ConnectionError(f"Max retries exceeded, payload key {_BLS_SECRET}"),
])
def test_bls_key_never_reaches_logs_or_the_raised_error(
    temp_dirs, monkeypatch, caplog, failure,
):
    """The BLS key travels in the request body, and a request error can
    carry the request with it. The error that reaches the pipeline must
    be rebuilt without the key and must not chain to the original."""
    monkeypatch.setattr(extract, "BLS_API_KEY", _BLS_SECRET)
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)
    if isinstance(failure, requests.exceptions.HTTPError):
        failure.response = MagicMock(status_code=400 if "400" in str(failure) else 500)
    monkeypatch.setattr("requests.post", MagicMock(side_effect=failure))

    with caplog.at_level("DEBUG"):
        with pytest.raises(type(failure)) as excinfo:
            extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)

    assert _BLS_SECRET not in str(excinfo.value)
    assert "REDACTED" in str(excinfo.value)
    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__
    for record in caplog.records:
        assert _BLS_SECRET not in record.getMessage()
        assert _BLS_SECRET not in str(record.__dict__)


def test_bls_error_message_echoing_the_key_is_redacted(temp_dirs, monkeypatch):
    """A REQUEST_FAILED message is upstream text and may repeat the key."""
    monkeypatch.setattr(extract, "BLS_API_KEY", _BLS_SECRET)
    mock_post = MagicMock()
    mock_post.return_value.json.return_value = {
        "status": "REQUEST_FAILED",
        "message": [f"Invalid registrationkey={_BLS_SECRET}"],
    }
    monkeypatch.setattr("requests.post", mock_post)

    with pytest.raises(RuntimeError, match="BLS API Error") as excinfo:
        extract.fetch_bls_data({"TEST": "TEST123"}, 2024, 2024)

    assert _BLS_SECRET not in str(excinfo.value)
    assert "REDACTED" in str(excinfo.value)


# ==========================================================
# ERS URL Discovery Tests
# ==========================================================


def test_get_dynamic_ers_url_falls_back_on_failure(monkeypatch):
    """When discovery raises an exception, the fallback URL is returned."""
    monkeypatch.setattr("requests.get", MagicMock(side_effect=Exception("timeout")))

    url = extract.get_dynamic_ers_url()

    assert url == extract._ERS_FALLBACK_URL


def test_get_dynamic_ers_url_picks_the_outlook_csv_among_other_cpi_files(monkeypatch):
    """The outlook page lists several CPI files whose names mention the
    consumer price index; only the year-range "changes in" file is the
    outlook. Hrefs as the page served them in November 2026, reordered so
    the other files come first."""
    hrefs = [
        "/media/6464/historical-consumer-price-index-cpi-forecast-series.csv?v=86343",
        "/media/6456/consumer-price-index-cpi-forecasts-previously-published-estimates.csv"
        "?v=90386",
        "/media/6462/annual-percent-changes-in-selected-consumer-price-indexes-1974-through-2025"
        ".csv?v=60740",
        "/media/6459/changes-in-consumer-price-indexes-2024-through-2027.xlsx?v=61352",
        "/media/6460/changes-in-consumer-price-indexes-2024-through-2027.csv?v=81298",
    ]
    page = "\n".join(f'<a href="{href}">Download</a>' for href in hrefs)
    response = MagicMock(status_code=200, text=page)
    monkeypatch.setattr("requests.get", MagicMock(return_value=response))

    url = extract.get_dynamic_ers_url()

    assert url == (
        "https://www.ers.usda.gov/media/6460/"
        "changes-in-consumer-price-indexes-2024-through-2027.csv?v=81298"
    )


def test_get_dynamic_ers_url_falls_back_when_the_page_has_no_outlook_csv(monkeypatch):
    response = MagicMock(status_code=200, text="<p>Summary findings, no files</p>")
    monkeypatch.setattr("requests.get", MagicMock(return_value=response))

    assert extract.get_dynamic_ers_url() == extract._ERS_FALLBACK_URL


# ==========================================================
# ERS Price Outlook Extraction Tests
# ==========================================================

def test_ers_first_run_writes_file(temp_dirs, monkeypatch):
    raw_dir, metadata_dir = temp_dirs

    csv_text = "Category,Year,Forecast_Midpoint\nAll food,2024,2.1\nFood at home,2024,1.8\n"
    mock_get = MagicMock()
    mock_get.return_value.text = csv_text
    monkeypatch.setattr("requests.get", mock_get)
    monkeypatch.setattr(extract, "get_dynamic_ers_url", lambda: "https://fake.url/test.csv")

    extract.fetch_ers_price_outlook()

    assert len(list(raw_dir.glob("ERS_cpi_forecasts_*.json"))) == 1
    assert (metadata_dir / "ERS_cpi_forecasts_metadata.json").exists()


def test_ers_no_change_skips_write(temp_dirs, monkeypatch):
    raw_dir, _ = temp_dirs

    csv_text = "Category,Year,Forecast_Midpoint\nAll food,2024,2.1\n"
    mock_get = MagicMock()
    mock_get.return_value.text = csv_text
    monkeypatch.setattr("requests.get", mock_get)
    monkeypatch.setattr(extract, "get_dynamic_ers_url", lambda: "https://fake.url/test.csv")

    extract.fetch_ers_price_outlook()
    extract.fetch_ers_price_outlook()

    assert len(list(raw_dir.glob("ERS_cpi_forecasts_*.json"))) == 1


def test_ers_http_error_raises(temp_dirs, monkeypatch):
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)
    monkeypatch.setattr(extract, "get_dynamic_ers_url", lambda: "https://fake.url/test.csv")

    mock_get = MagicMock()
    mock_get.return_value.raise_for_status.side_effect = requests.exceptions.HTTPError("403")
    monkeypatch.setattr("requests.get", mock_get)

    with pytest.raises(requests.exceptions.HTTPError):
        extract.fetch_ers_price_outlook()


