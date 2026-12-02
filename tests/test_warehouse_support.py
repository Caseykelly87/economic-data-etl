"""The two pieces of the warehouse that live next to Python code: the
DATABASE_URL to dbt-profile bridge, and the rule-group seed that must
agree with the evaluation script."""

from __future__ import annotations

import csv
import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE = REPO_ROOT / "warehouse"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


run_dbt = _load("run_dbt", WAREHOUSE / "run_dbt.py")


@pytest.mark.parametrize("scheme", ["postgresql", "postgres", "postgresql+psycopg2"])
def test_profile_env_splits_the_url_dbt_needs_in_parts(scheme):
    env = run_dbt.profile_env(
        f"{scheme}://ks%40user:p%3Ass@ep-x.neon.tech:6543/ks_db?sslmode=require"
        "&channel_binding=require",
    )
    assert env == {
        "KS_PG_HOST": "ep-x.neon.tech",
        "KS_PG_PORT": "6543",
        "KS_PG_USER": "ks@user",
        "KS_PG_PASSWORD": "p:ss",
        "KS_PG_DBNAME": "ks_db",
        "KS_PG_SSLMODE": "require",
    }


def test_profile_env_defaults_the_port_and_leaves_sslmode_to_the_profile():
    env = run_dbt.profile_env("postgres://u@localhost/db")
    assert env["KS_PG_PORT"] == "5432"
    assert "KS_PG_SSLMODE" not in env


@pytest.mark.parametrize("url", ["mysql://u:secret@h/db", "postgres://u:secret@h/"])
def test_profile_env_refuses_what_dbt_cannot_use_without_echoing_secrets(url):
    with pytest.raises(SystemExit) as excinfo:
        run_dbt.profile_env(url)
    assert "secret" not in str(excinfo.value)


def test_run_dbt_without_database_url_is_a_usage_error(monkeypatch, capsys):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert run_dbt.main(["build"]) == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err


def test_rule_group_seed_matches_the_scored_rules_of_the_evaluation():
    evaluate = _load("evaluate_detection", REPO_ROOT / "scripts" / "evaluate_detection.py")
    with (WAREHOUSE / "seeds" / "detection_rule_groups.csv").open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    scored = {
        r["rule_id"]: tuple(r["target_anomaly_types"].split())
        for r in rows if r["rule_group"] == "scored"
    }
    unscored = tuple(r["rule_id"] for r in rows if r["rule_group"] == "unscored")
    assert scored == evaluate.SCORED_RULES
    assert unscored == evaluate.UNSCORED_RULES


@pytest.mark.parametrize("role", ["api_reader", "ks_read_only", "r1"])
def test_read_role_names_that_are_plain_identifiers_are_accepted(role):
    run_dbt.check_read_role(role)


@pytest.mark.parametrize("role", ["Reader", "api reader", "x; drop table y", '"q"', "1abc"])
def test_read_role_names_that_would_need_quoting_are_refused(role):
    """The role name goes into GRANT statements unquoted, so anything
    other than a lower-case identifier is refused before dbt runs."""
    with pytest.raises(SystemExit):
        run_dbt.check_read_role(role)


def test_run_dbt_refuses_a_bad_read_role_before_running_dbt(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgres://u@localhost/db")
    monkeypatch.setenv("KS_READ_ROLE", "x; drop table y")
    with pytest.raises(SystemExit):
        run_dbt.main(["build"])
