import csv
import functools
import hashlib
import json
import logging
import random
import re
import time
from io import StringIO

import requests

# Macro pipeline uses stdlib logging rather than structlog. The grocery
# pipeline (sim_ingest.py, sim_transform.py, detect_*.py) uses structlog
# directly; the asymmetry is intentional. The macro side was the first
# to ship and its log surface is mature; observability.py's structlog
# stdlib bridge renders these stdlib calls through the same pipeline.
from src.atomic_io import write_text_atomic
from src.business_time import business_now
from src.config import (
    BLS_API_KEY,
    DATA_METADATA_DIR,
    DATA_RAW_DIR,
    ERS_OUTLOOK_URL,
    FRED_API_KEY,
)
from src.observability import redact_secrets as _redact_log_text

# ==========================================================
# Utility Functions
# ==========================================================

FRED_OBSERVATIONS_URL = "https://api.stlouisfed.org/fred/series/observations"
BLS_DATA_URL = "https://api.bls.gov/publicAPI/v2/timeseries/data/"

def redact_secrets(text: str) -> str:
    """Mask API keys in text bound for logs or exception messages.

    requests includes the full request URL in HTTP and connection error
    text, and FRED takes its key as a query parameter. Masks any
    ``api_key=`` / ``registrationkey=`` value and the configured key
    values themselves. The log formatter applies the same masking to
    every record (:func:`src.observability.redact_secrets`); this copy
    also covers the text of errors that are raised.
    """
    text = _redact_log_text(text)
    for secret in (FRED_API_KEY, BLS_API_KEY):
        if secret:
            text = text.replace(secret, "REDACTED")
    return text


def _redacted(exc: requests.exceptions.RequestException):
    """Rebuild a requests exception with its key-bearing text masked.

    Keeps the type and the response, so the retry decorator can still
    read the status code.
    """
    return type(exc)(redact_secrets(str(exc)), response=getattr(exc, "response", None))


def compute_hash(data: object) -> str:
    """Create SHA256 hash of JSON data for revision detection."""
    encoded = json.dumps(data, sort_keys=True).encode()
    return hashlib.sha256(encoded).hexdigest()


def load_metadata(source: str, identifier: str) -> dict:
    """Load the series' metadata file, or {} when there is none.

    The file only caches the last payload hash, so one that cannot be read
    or parsed is treated as missing, with a warning, rather than failing
    the series on every run until someone deletes it.
    """
    metadata_path = DATA_METADATA_DIR / f"{source}_{identifier}_metadata.json"
    if not metadata_path.exists():
        return {}
    try:
        data = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logging.warning(
            "Ignoring unreadable metadata file %s (%s); the series is fetched as new.",
            metadata_path.name,
            type(exc).__name__,
        )
        return {}
    return data if isinstance(data, dict) else {}


def save_metadata(source: str, identifier: str, metadata: dict):
    """Persist metadata to disk. The JSON is built first and written to a
    temporary file that replaces the old one, so a failed write leaves the
    previous file as it was."""
    metadata_path = DATA_METADATA_DIR / f"{source}_{identifier}_metadata.json"
    write_text_atomic(json.dumps(metadata, indent=2), metadata_path)


def get_storage_path(source, identifier):
    """Daily snapshot naming convention; the day is the America/Chicago date."""
    datestamp = business_now().strftime("%Y_%m_%d")
    filename = f"{source}_{identifier}_{datestamp}.json"
    return DATA_RAW_DIR / filename


# 4xx answers that mean "try again later" rather than "the request is wrong".
RETRYABLE_4XX = frozenset({408, 429})
MAX_RETRY_AFTER_SECONDS = 60


def _retry_after(error: requests.exceptions.HTTPError) -> float:
    """Seconds a 429 answer asks the client to wait (``Retry-After`` in
    seconds), capped at :data:`MAX_RETRY_AFTER_SECONDS`; 0 otherwise."""
    response = error.response
    if response is None or response.status_code != 429:
        return 0
    value = str(response.headers.get("Retry-After", "")).strip()
    return min(int(value), MAX_RETRY_AFTER_SECONDS) if value.isdigit() else 0


def fetch_with_retry(func):
    """Retry decorator with exponential backoff for transient network errors.

    Retries on connection errors, timeouts, 5xx HTTP errors, 408 (request
    timeout) and 429 (rate limited). Other 4xx HTTP errors fail at once;
    they are client errors (bad credentials, malformed requests, missing
    endpoints) that will not succeed on retry. A 429 with a numeric
    ``Retry-After`` waits at least that long (capped at a minute).
    """
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        for attempt in range(3):
            try:
                return func(*args, **kwargs)
            except requests.exceptions.HTTPError as e:
                message = redact_secrets(str(e))
                status = getattr(e.response, "status_code", None)
                if status is not None and 400 <= status < 500 and status not in RETRYABLE_4XX:
                    logging.error(
                        f"4xx response from upstream, not retrying: {message}",
                        extra={
                            "source": "http_client",
                            "status_code": status,
                            "error": message,
                            "error_type": type(e).__name__,
                        },
                    )
                    raise
                logging.warning(
                    f"Attempt {attempt+1} failed (HTTP {status}): {message}",
                    extra={
                        "source": "http_client",
                        "attempt": attempt + 1,
                        "status_code": status,
                        "error": message,
                        "error_type": type(e).__name__,
                    },
                )
                if attempt < 2:
                    time.sleep(max(2 ** attempt + random.uniform(0, 1), _retry_after(e)))
                else:
                    raise
            except requests.exceptions.RequestException as e:
                message = redact_secrets(str(e))
                logging.warning(
                    f"Attempt {attempt+1} failed: {message}",
                    extra={
                        "source": "http_client",
                        "attempt": attempt + 1,
                        "error": message,
                        "error_type": type(e).__name__,
                    },
                )
                if attempt < 2:
                    time.sleep(2 ** attempt + random.uniform(0, 1))
                else:
                    raise
    return wrapper


# ==========================================================
# FRED Extraction (incremental from the loaded data)
# ==========================================================

def _observation_pairs(observations: list[dict]) -> list[list]:
    """The part of a FRED payload that is data: (date, value) pairs.

    FRED stamps every observation with realtime_start / realtime_end,
    which move with each vintage even when the value does not, so they
    are left out of the change hash.
    """
    return [[o.get("date"), o.get("value")] for o in observations]


@fetch_with_retry
def fetch_fred_data(series_id, observation_start=None):
    """Fetch one FRED series and snapshot it when its data changed.

    ``observation_start`` is the incremental watermark, normally the
    latest date already loaded for the series
    (:func:`src.load.latest_observation_dates`). ``None`` fetches the
    full history, which is what an empty database needs. Observations
    before the watermark are not refetched, so revisions to them are
    not picked up by an incremental run.
    """
    if not FRED_API_KEY:
        raise ValueError("FRED_API_KEY not set.")

    metadata = load_metadata("FRED", series_id)

    params = {
        "series_id": series_id,
        "api_key": FRED_API_KEY,
        "file_type": "json"
    }

    if observation_start:
        params["observation_start"] = observation_start

    try:
        response = requests.get(FRED_OBSERVATIONS_URL, params=params, timeout=10)
        response.raise_for_status()
    except requests.exceptions.RequestException as exc:
        # The original error text holds the request URL and the key;
        # "from None" keeps it out of chained tracebacks as well.
        raise _redacted(exc) from None

    data = response.json()

    if "observations" not in data:
        raise ValueError(f"Malformed FRED response for {series_id}")

    new_hash = compute_hash(_observation_pairs(data.get("observations", [])))
    old_hash = metadata.get("last_hash")

    if old_hash == new_hash:
        logging.info(
            f"No changes detected for FRED {series_id}, skipping write",
            extra={"source": "fred", "series_id": series_id, "status": "skipped"},
        )
        return data

    filepath = get_storage_path("FRED", series_id)
    with open(filepath, "w") as f:
        json.dump(data, f)

    save_metadata("FRED", series_id, {
        "last_hash": new_hash,
        "last_updated": business_now().isoformat()
    })

    logging.info(
        f"Extracted / Updated FRED: {series_id}",
        extra={"source": "fred", "series_id": series_id, "status": "updated"},
    )
    return data


# ==========================================================
# BLS Extraction (Revision Aware Batch)
# ==========================================================

@fetch_with_retry
def fetch_bls_data(series_dict, start_year, end_year):
    """Batch-fetch all BLS series and persist a single raw JSON snapshot."""

    if not BLS_API_KEY:
        raise ValueError("BLS_API_KEY not set.")

    identifier = "batch_pull"
    metadata = load_metadata("BLS", identifier)

    series_ids = list(series_dict.values())

    headers = {'Content-type': 'application/json'}
    payload = {
        "seriesid": series_ids,
        "startyear": str(start_year),
        "endyear": str(end_year),
        "registrationkey": BLS_API_KEY
    }

    try:
        response = requests.post(BLS_DATA_URL, json=payload, headers=headers, timeout=15)
        response.raise_for_status()
    except requests.exceptions.RequestException as exc:
        # The key travels in the request body, which a request error can
        # carry; rebuild the error without it and drop the chain.
        raise _redacted(exc) from None

    data = response.json()

    if data.get("status") != "REQUEST_SUCCEEDED":
        raise RuntimeError(
            redact_secrets(f"BLS API Error: {data.get('message')}")
        )

    new_hash = compute_hash(data.get("Results", {}).get("series", []))
    old_hash = metadata.get("last_hash")

    if old_hash == new_hash:
        logging.info(
            "No changes detected for BLS batch pull",
            extra={"source": "bls", "status": "skipped"},
        )
        return data

    filepath = get_storage_path("BLS", identifier)
    with open(filepath, "w") as f:
        json.dump(data, f)

    save_metadata("BLS", identifier, {
        "last_hash": new_hash,
        "last_updated": business_now().isoformat()
    })

    logging.info(
        "Extracted / Updated BLS Batch",
        extra={"source": "bls", "status": "updated"},
    )
    return data


def missing_bls_series(data: dict, requested: list[str]) -> list[str]:
    """The requested series a BLS batch answer does not hold.

    BLS answers REQUEST_SUCCEEDED for a batch even when it leaves series
    out; the reason, when it gives one, is in the answer's ``message``
    list, which is logged here as a warning.
    """
    returned = {s.get("seriesID") for s in data.get("Results", {}).get("series", [])}
    messages = [m for m in data.get("message", []) or [] if m]
    if messages:
        logging.warning(
            redact_secrets(f"BLS messages: {messages}"),
            extra={"source": "bls", "status": "warning", "messages": messages},
        )
    return [sid for sid in requested if sid not in returned]


# ==========================================================
# ERS URL Discovery
# ==========================================================

_ERS_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

_ERS_FALLBACK_URL = (
    "https://www.ers.usda.gov/media/6460/"
    "changes-in-consumer-price-indexes-2024-through-2027.csv"
)

# The outlook file is "changes in consumer price indexes, YYYY through
# YYYY". The same page links other CPI files (the 1974-onward annual
# history, the forecast history, archived estimates) that must not match.
_ERS_OUTLOOK_CSV_HREF = re.compile(
    r'href="([^"]*changes-in-consumer-price-indexes-\d{4}-through-\d{4}\.csv[^"]*)"',
    re.IGNORECASE,
)


def get_dynamic_ers_url() -> str:
    """
    Scrape the ERS Food Price Outlook page to find the current CSV link.
    The file name carries the year range, which moves each year.
    Returns the fallback URL if discovery fails.
    """
    try:
        response = requests.get(ERS_OUTLOOK_URL, headers=_ERS_BROWSER_HEADERS, timeout=10)
        if response.status_code == 200:
            match = _ERS_OUTLOOK_CSV_HREF.search(response.text)
            if match:
                raw = match.group(1)
                url = raw if raw.startswith("http") else "https://www.ers.usda.gov" + raw
                logging.info(
                    f"ERS URL discovered: {url}",
                    extra={"source": "ers", "discovered_url": url, "status": "discovered"},
                )
                return url
    except Exception as e:
        logging.warning(
            f"ERS URL discovery failed: {e}",
            extra={
                "source": "ers",
                "status": "discovery_failed",
                "error": str(e),
                "error_type": type(e).__name__,
            },
        )

    logging.warning(
        f"Using ERS fallback URL; update _ERS_FALLBACK_URL if this 404s: {_ERS_FALLBACK_URL}",
        extra={"source": "ers", "fallback_url": _ERS_FALLBACK_URL, "status": "using_fallback"},
    )
    return _ERS_FALLBACK_URL

# ==========================================================
# USDA ERS Extraction (Revision Aware)
# ==========================================================

@fetch_with_retry
def fetch_ers_price_outlook():
    """Download USDA ERS CPI Forecasts CSV and persist as a raw JSON snapshot."""

    identifier = "cpi_forecasts"
    metadata = load_metadata("ERS", identifier)

    csv_url = get_dynamic_ers_url()

    headers = _ERS_BROWSER_HEADERS
    response = requests.get(csv_url, headers=headers, timeout=15)
    if response.status_code == 404:
        raise ValueError(
            "ERS CSV URL returned 404. Update _ERS_FALLBACK_URL in extract.py.\n"
            "Get the current URL from: https://www.ers.usda.gov/data-products/food-price-outlook/"
        )
    response.raise_for_status()


    reader = csv.DictReader(StringIO(response.text))
    rows = [dict(row) for row in reader]
    data = {"rows": rows}

    new_hash = compute_hash(data)
    old_hash = metadata.get("last_hash")

    if old_hash == new_hash:
        logging.info(
            "No changes detected for ERS CPI Forecasts, skipping write",
            extra={"source": "ers", "dataset": "cpi_forecasts", "status": "skipped"},
        )
        return data

    filepath = get_storage_path("ERS", identifier)
    with open(filepath, "w") as f:
        json.dump(data, f)

    save_metadata("ERS", identifier, {
        "last_hash": new_hash,
        "last_updated": business_now().isoformat(),
    })

    logging.info(
        "Extracted / Updated ERS CPI Forecasts",
        extra={"source": "ers", "dataset": "cpi_forecasts", "status": "updated"},
    )
    return data
