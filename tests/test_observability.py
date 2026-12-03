"""Tests for the structlog configurator."""

from __future__ import annotations

import io
import json
import logging
import os
from contextlib import redirect_stdout
from unittest.mock import patch

import pytest
import structlog

from src.observability import configure_logging


@pytest.fixture(autouse=True)
def reset_structlog():
    structlog.reset_defaults()
    yield
    structlog.reset_defaults()


class TestConfigureLogging:
    def test_defaults_are_json_lines_at_info_when_stdout_is_not_a_terminal(self):
        """With neither LOG_FORMAT nor LOG_LEVEL set, output piped to a file
        or a log collector is one JSON object per line and info passes
        while debug does not; calling configure_logging twice changes
        nothing."""
        env = {k: v for k, v in os.environ.items() if k not in ("LOG_FORMAT", "LOG_LEVEL")}
        with patch.dict(os.environ, env, clear=True):
            buf = io.StringIO()
            with redirect_stdout(buf):
                configure_logging()
                configure_logging()
                logger = structlog.get_logger("test")
                logger.debug("debug_event")
                logger.info("info_event", row_count=1)
            lines = buf.getvalue().strip().splitlines()
        assert [json.loads(line)["event"] for line in lines] == ["info_event"]
        assert len(logging.getLogger().handlers) == 1

    def test_json_format_emits_parseable_json(self):
        with patch.dict(os.environ, {"LOG_FORMAT": "json"}, clear=False):
            configure_logging()
            buf = io.StringIO()
            with redirect_stdout(buf):
                logger = structlog.get_logger("test")
                logger.info("test_event", row_count=42, source="fred")
            line = buf.getvalue().strip().split("\n")[-1]
            assert line, "expected at least one line of json output"
            payload = json.loads(line)
            assert payload["event"] == "test_event"
            assert payload["row_count"] == 42
            assert payload["source"] == "fred"
            assert "timestamp" in payload
            assert payload["level"] == "info"

    def test_log_level_env_var_filters_below_threshold(self):
        with patch.dict(os.environ, {"LOG_LEVEL": "warning", "LOG_FORMAT": "json"}, clear=False):
            configure_logging()
            buf = io.StringIO()
            with redirect_stdout(buf):
                logger = structlog.get_logger("test")
                logger.info("info_message")
                logger.warning("warn_message")
            output = buf.getvalue()
            assert "info_message" not in output
            assert "warn_message" in output
