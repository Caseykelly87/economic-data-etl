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


@pytest.mark.parametrize("argument, env, expected", [
    ("cloud-scheduler", "schedule", "cloud-scheduler"),
    (None, "schedule", "schedule"),
    (None, None, None),
    (None, "", None),
    ("", "", None),
    (None, "workflow_dispatch", "workflow_dispatch"),
    ("  ", "cloud-scheduler", "cloud-scheduler"),
    ("  ", "", None),
])
def test_the_trigger_argument_wins_over_the_environment(monkeypatch, argument, env, expected):
    """A workflow can pass the trigger either way. An empty value (an
    unset workflow input) means no trigger, not a bad one."""
    if env is None:
        monkeypatch.delenv(grocery_cli.TRIGGER_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(grocery_cli.TRIGGER_ENV_VAR, env)
    assert grocery_cli.resolve_trigger(argument) == expected


@pytest.mark.parametrize("value", ["Cloud-Scheduler", "cloud scheduler", "x" * 33, "a;b", "é"])
def test_a_trigger_that_is_not_a_short_token_is_refused(value):
    with pytest.raises(ValueError, match="lower-case letters"):
        grocery_cli.resolve_trigger(value)


@pytest.mark.parametrize("command", [
    ["run-daily", "--sim-output-root", "x", "--through", "2026-01-01"],
    ["backfill", "--sim-output-root", "x", "--start", "2026-01-01", "--end", "2026-01-01"],
])
def test_a_bad_trigger_argument_is_a_usage_error_before_any_database_work(
    monkeypatch, capsys, command,
):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u@127.0.0.1:1/nowhere?connect_timeout=1")
    with pytest.raises(SystemExit) as excinfo:
        grocery_cli.main([*command, "--trigger", "Not A Token"])
    assert excinfo.value.code == 2
    assert "--trigger" in capsys.readouterr().err


@pytest.mark.parametrize("argument", [None, "", "   "])
def test_a_bad_trigger_in_the_environment_is_refused_whenever_it_would_be_used(
    monkeypatch, argument,
):
    """A blank argument falls back to the environment like an empty one,
    so a bad variable cannot slip past behind it."""
    monkeypatch.setenv(grocery_cli.TRIGGER_ENV_VAR, "Cloud Scheduler")
    with pytest.raises(ValueError, match="lower-case letters"):
        grocery_cli.resolve_trigger(argument)


def test_a_bad_trigger_in_the_environment_is_a_usage_error_naming_the_variable(
    monkeypatch, capsys,
):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u@127.0.0.1:1/nowhere?connect_timeout=1")
    monkeypatch.setenv(grocery_cli.TRIGGER_ENV_VAR, "Cloud Scheduler")
    with pytest.raises(SystemExit) as excinfo:
        grocery_cli.main([
            "run-daily", "--sim-output-root", "x", "--through", "2026-01-01", "--trigger", " ",
        ])
    assert excinfo.value.code == 2
    assert grocery_cli.TRIGGER_ENV_VAR in capsys.readouterr().err
