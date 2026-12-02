"""grocery_cli paths that need no database."""

from __future__ import annotations

import subprocess

import pytest

from src import grocery_cli


@pytest.mark.parametrize("code, expected", [(0, "succeeded"), (1, "failed")])
def test_macro_refresh_status_follows_the_macro_exit_code(monkeypatch, code, expected):
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, code)

    monkeypatch.setattr(grocery_cli.subprocess, "run", fake_run)
    assert grocery_cli.run_macro_refresh() == expected
    assert calls[0][1:] == ["-m", "src.main"]


def test_a_macro_refresh_that_times_out_is_failed(monkeypatch):
    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd, 1)

    monkeypatch.setattr(grocery_cli.subprocess, "run", fake_run)
    assert grocery_cli.run_macro_refresh() == "failed"


def test_an_unsupported_database_url_exits_1_without_echoing_it(monkeypatch, capsys):
    monkeypatch.setenv("DATABASE_URL", "mysql://user:hunter2@db/app")
    monkeypatch.setenv("LOG_FORMAT", "json")
    assert grocery_cli.main(["pending-dates"]) == 1
    out = capsys.readouterr().out
    assert "database_config_failed" in out and "hunter2" not in out


def test_backfill_with_end_before_start_is_a_usage_error(monkeypatch):
    with pytest.raises(SystemExit) as excinfo:
        grocery_cli.main([
            "backfill", "--sim-output-root", "x", "--start", "2024-02-01", "--end", "2024-01-01",
        ])
    assert excinfo.value.code == 2


def test_a_malformed_date_is_a_usage_error():
    with pytest.raises(SystemExit) as excinfo:
        grocery_cli.main(["run-daily", "--sim-output-root", "x", "--through", "01/02/2026"])
    assert excinfo.value.code == 2


def test_an_unreachable_database_exits_1(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u@127.0.0.1:1/nowhere?connect_timeout=1")
    assert grocery_cli.main(["run-daily", "--sim-output-root", "x", "--through", "2026-01-01"]) == 1
