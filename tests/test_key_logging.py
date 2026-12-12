"""The API keys never reach the log, at any level, through the real
HTTP stack.

``requests`` and ``urllib3`` log every request line at debug level, and
FRED takes its key in the query string, so ``--verbose`` or
``LOG_LEVEL=debug`` used to print it. These tests run the real fetch
functions against a local HTTP server with the logging the CLIs set up,
at debug, and read everything that was printed.
"""

from __future__ import annotations

import io
import json
import threading
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
import requests
import structlog

from src import extract
from src.observability import configure_logging

FRED_KEY = "fredkey0123456789abcdef0123456789"
BLS_KEY = "blskey9876543210fedcba9876543210"


class _Upstream(BaseHTTPRequestHandler):
    """Answers like FRED and BLS. ``status`` sets the HTTP status of every
    answer, so error paths go through the same stack."""

    status = 200

    def do_GET(self):  # noqa: N802 - the http.server hook name
        self._answer({"observations": [{"date": "2024-01-01", "value": "4.0"}]})

    def do_POST(self):  # noqa: N802
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self._answer({"status": "REQUEST_SUCCEEDED", "message": [], "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [
                {"year": "2024", "period": "M01", "value": "312.0"},
            ]},
        ]}})

    def _answer(self, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(type(self).status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # keep the server itself quiet
        pass


@pytest.fixture
def upstream(monkeypatch, temp_dirs):
    """A local server standing in for FRED and BLS, the keys set as the
    CLIs see them, and logging configured at debug as ``--verbose`` does."""
    server = HTTPServer(("127.0.0.1", 0), _Upstream)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    monkeypatch.setattr(extract, "FRED_OBSERVATIONS_URL", f"{base}/fred/series/observations")
    monkeypatch.setattr(extract, "BLS_DATA_URL", f"{base}/publicAPI/v2/timeseries/data/")
    monkeypatch.setattr(extract, "FRED_API_KEY", FRED_KEY)
    monkeypatch.setattr(extract, "BLS_API_KEY", BLS_KEY)
    monkeypatch.setenv("FRED_API_KEY", FRED_KEY)
    monkeypatch.setenv("BLS_API_KEY", BLS_KEY)
    monkeypatch.setenv("LOG_LEVEL", "debug")
    monkeypatch.setenv("LOG_FORMAT", "json")
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)
    _Upstream.status = 200
    yield
    server.shutdown()
    server.server_close()
    structlog.reset_defaults()


def _run_logged(call) -> str:
    """Configure logging as the CLIs do, run ``call``, return the output."""
    out = io.StringIO()
    with redirect_stdout(out):
        configure_logging()
        try:
            call()
        except requests.exceptions.RequestException:
            pass
    return out.getvalue()


def test_a_debug_run_logs_the_fred_request_without_the_key(upstream):
    output = _run_logged(lambda: extract.fetch_fred_data("UNRATE"))
    # The HTTP library's own request line was logged, through our handler.
    request_lines = [line for line in output.splitlines() if "/fred/series/observations" in line]
    assert request_lines, output
    assert any("api_key=REDACTED" in line for line in request_lines)
    assert FRED_KEY not in output


def test_a_debug_run_logs_the_bls_request_without_the_key(upstream):
    output = _run_logged(lambda: extract.fetch_bls_data({"CPI_URBAN": "CUUR0000SA0"}, 2024, 2024))
    assert "/publicAPI/v2/timeseries/data/" in output
    assert BLS_KEY not in output


@pytest.mark.parametrize("status", [500, 404])
def test_failed_requests_log_without_the_key(upstream, status):
    _Upstream.status = status
    output = _run_logged(lambda: extract.fetch_fred_data("UNRATE"))
    assert str(status) in output
    assert FRED_KEY not in output
