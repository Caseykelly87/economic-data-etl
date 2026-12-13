"""Structlog configuration for the ETL pipeline.

Single entry point: configure_logging(). Called once at startup from
the CLI entry points (main.py, sim_cli.py and detect_cli.py). The
configuration applies to both structlog loggers (created via
structlog.get_logger()) and the stdlib logging loggers (created via
logging.getLogger()): they share the same renderer and level filter
through structlog's stdlib bridge.

Output format
-------------
- Auto-detect: console (colored, human-friendly) when stdout is a tty,
  json (single-line, machine-parseable) otherwise.
- Override: set LOG_FORMAT=json or LOG_FORMAT=console.

Log level
---------
- LOG_LEVEL env var (case-insensitive). Defaults to info.
- Valid values: debug, info, warning, error, critical.

Secrets
-------
Every record, structlog's own and the stdlib ones (including the HTTP
library's debug lines, which print request URLs), passes
``redact_secrets`` before it is rendered: any ``api_key=`` or
``registrationkey=`` value, and the values of ``FRED_API_KEY`` and
``BLS_API_KEY``, become ``REDACTED``. This holds at every level.

Windows note
------------
On Windows, stdout defaults to cp1252 encoding which cannot render
arbitrary non-ASCII characters that may appear in log message strings
or in third-party library output. The configurator reconfigures
stdout to utf-8 with errors="replace" as a defensive measure so that
piped or redirected output never raises UnicodeEncodeError regardless
of what content downstream code emits.
"""

from __future__ import annotations

import io
import logging
import os
import re
import sys
from typing import Any

import structlog
from structlog.typing import Processor


def _resolve_level() -> int:
    raw = os.environ.get("LOG_LEVEL", "info").lower()
    mapping = {
        "debug": logging.DEBUG,
        "info": logging.INFO,
        "warning": logging.WARNING,
        "error": logging.ERROR,
        "critical": logging.CRITICAL,
    }
    return mapping.get(raw, logging.INFO)


def _resolve_format() -> str:
    raw = os.environ.get("LOG_FORMAT", "").lower()
    if raw in ("json", "console"):
        return raw
    return "console" if sys.stdout.isatty() else "json"


# Environment variables whose values are secrets; their values are
# masked wherever they appear in a log record.
SECRET_ENV_VARS = ("FRED_API_KEY", "BLS_API_KEY")
_SECRET_PARAMS = re.compile(r"(api_key|registrationkey)=[^&\s'\"]+", re.IGNORECASE)


def redact_secrets(text: str) -> str:
    """Mask API keys in ``text``: query or form parameters named
    ``api_key`` or ``registrationkey``, and the configured key values."""
    text = _SECRET_PARAMS.sub(r"\1=REDACTED", text)
    for name in SECRET_ENV_VARS:
        secret = os.environ.get(name)
        if secret:
            text = text.replace(secret, "REDACTED")
    return text


def _redact(value: Any) -> Any:
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, dict):
        return {k: _redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_redact(v) for v in value)
    return value


def _redact_event(logger, method_name, event_dict):
    """Mask secrets in every string of a record, the message and a
    rendered traceback included. Runs after exception formatting and
    before the renderer, for structlog and stdlib records alike."""
    return {
        key: value if key in ("_record", "_from_structlog") else _redact(value)
        for key, value in event_dict.items()
    }


def _add_logger_name_safe(logger, method_name, event_dict):
    """Tolerant of loggers without a .name attribute (e.g. PrintLogger)."""
    name = getattr(logger, "name", None)
    if name is not None:
        event_dict["logger"] = name
    return event_dict


def configure_logging() -> None:
    """Configure structlog and the stdlib logging bridge.

    Called once at startup. Idempotent: calling twice is safe.
    """
    if isinstance(sys.stdout, io.TextIOWrapper):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except ValueError:
            pass

    level = _resolve_level()
    output_format = _resolve_format()

    timestamper = structlog.processors.TimeStamper(fmt="iso", utc=True)

    shared_processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        _add_logger_name_safe,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.stdlib.ExtraAdder(),
        timestamper,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        _redact_event,
    ]

    renderer: Processor
    if output_format == "json":
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=sys.stdout.isatty())

    structlog.configure(
        processors=shared_processors + [renderer],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processor=renderer,
            foreign_pre_chain=shared_processors,
        )
    )

    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
