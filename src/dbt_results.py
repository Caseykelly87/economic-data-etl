"""Record a dbt build's results in ``ops.dbt_builds`` and ``ops.dbt_test_results``.

``python -m src.dbt_results record --results warehouse/target/run_results.json
[--manifest warehouse/target/manifest.json] [--load-id N] [--not-before TIME]``

dbt writes ``run_results.json`` at the end of every build, also one
stopped by a failing test. This command reads it after the build and
writes one build row (dbt's invocation id, the newest landing load, the
start and finish, whether it succeeded and the test and model counts by
status) and one row per test (status, failing rows, seconds), in one
transaction. With ``--manifest`` each generic test also names the model
it is attached to. dbt's message text is not stored: for an errored test
it can carry SQL and database text.

- A build whose invocation id is already recorded is left as it is
  (exit 0), so recording twice is harmless.
- ``--not-before`` refuses a results file written before that time, so a
  file left by an earlier build is never recorded as this one.
- ``--load-id`` is the newest landing load when the build started; the
  caller reads it before the build. Without it, the newest load now.
- The same transaction deletes the test rows of builds that finished
  more than RETENTION_DAYS days ago. Build rows are kept.

Exit codes: 0 recorded or already recorded; 1 not recorded (the file is
missing, unreadable, not a dbt results file or too old; the tables do
not exist yet; the database refused), with one ``dbt_results_not_recorded``
log event saying why; 2 usage error. The daily job calls this after the
build and only warns on a non-zero exit: recording never fails the
pipeline.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from src.db import DatabaseUrlError, create_db_engine, database_url_from_env, error_text, sqlstate
from src.observability import configure_logging

log = structlog.get_logger(__name__)

RETENTION_DAYS = 90

TEST_STATUSES = ("pass", "warn", "fail", "error", "skipped")
# dbt's statuses for a model node, mapped to the three the build row counts.
MODEL_STATUSES = {"success": "ok", "error": "error", "skipped": "skipped"}


class ResultsFileError(Exception):
    """The results file cannot be recorded: missing, unreadable, not a dbt
    results file, or written before the build it should describe."""


class NotMigratedError(Exception):
    """The tables do not exist yet: migration 0007 has not run."""


@dataclass(frozen=True)
class TestResult:
    test_id: str
    test_name: str
    model: str | None
    status: str
    failures: int | None
    seconds: float


@dataclass(frozen=True)
class BuildResults:
    invocation_id: str
    dbt_version: str
    started_at: datetime
    finished_at: datetime
    tests: list[TestResult] = field(default_factory=list)
    models: Counter[str] = field(default_factory=Counter)

    @property
    def test_counts(self) -> dict[str, int]:
        counts = Counter(t.status for t in self.tests)
        return {status: counts.get(status, 0) for status in TEST_STATUSES}

    @property
    def status(self) -> str:
        counts = self.test_counts
        failed = counts["fail"] + counts["error"] + self.models.get("error", 0)
        return "failed" if failed else "succeeded"


def _read_json(path: Path, what: str) -> dict[str, Any]:
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise ResultsFileError(f"no {what} at {path}") from None
    except OSError as exc:
        raise ResultsFileError(f"cannot read the {what} ({type(exc).__name__})") from None
    try:
        body = json.loads(raw)
    except ValueError:
        raise ResultsFileError(f"the {what} is not valid JSON") from None
    if not isinstance(body, dict):
        raise ResultsFileError(f"the {what} is not a JSON object")
    return body


def _time(value: Any, what: str) -> datetime:
    if not isinstance(value, str):
        raise ResultsFileError(f"the results file has no {what}")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ResultsFileError(f"the results file's {what} is not a time") from None
    if parsed.tzinfo is None:
        raise ResultsFileError(f"the results file's {what} has no time zone")
    return parsed


def _short_id(unique_id: str) -> str:
    """``test.knot_shore_warehouse.not_null_x.ab12`` -> ``not_null_x.ab12``."""
    parts = unique_id.split(".", 2)
    return parts[2] if len(parts) == 3 else unique_id


def _manifest_nodes(manifest: dict[str, Any] | None) -> dict[str, Any]:
    nodes = (manifest or {}).get("nodes")
    return nodes if isinstance(nodes, dict) else {}


def parse_results(results: dict[str, Any], manifest: dict[str, Any] | None = None) -> BuildResults:
    """The build described by a ``run_results.json`` body (and, when given,
    the manifest of the same build for test names and attached models)."""
    metadata = results.get("metadata")
    entries = results.get("results")
    if not isinstance(metadata, dict) or not isinstance(entries, list):
        raise ResultsFileError("the file is not a dbt results file (no metadata or results)")
    schema = str(metadata.get("dbt_schema_version", ""))
    if "run-results" not in schema:
        raise ResultsFileError("the file is not a dbt results file (wrong schema)")
    invocation_id = metadata.get("invocation_id")
    if not isinstance(invocation_id, str) or not invocation_id:
        raise ResultsFileError("the results file has no invocation id")
    finished_at = _time(metadata.get("generated_at"), "generated_at")
    started = metadata.get("invocation_started_at")
    started_at = _time(started, "invocation_started_at") if started else finished_at

    nodes = _manifest_nodes(manifest)
    tests: list[TestResult] = []
    models: Counter[str] = Counter()
    for entry in entries:
        if not isinstance(entry, dict):
            raise ResultsFileError("the results file has an entry that is not an object")
        unique_id = str(entry.get("unique_id", ""))
        status = str(entry.get("status", ""))
        if unique_id.startswith("model."):
            models[MODEL_STATUSES.get(status, "error")] += 1
            continue
        if not unique_id.startswith("test."):
            continue
        if status not in TEST_STATUSES:
            raise ResultsFileError(f"the results file has a test with status {status!r}")
        node = nodes.get(unique_id) or {}
        attached = node.get("attached_node")
        failures = entry.get("failures")
        tests.append(TestResult(
            test_id=_short_id(unique_id),
            test_name=str(node.get("name") or _short_id(unique_id).split(".")[0]),
            model=attached.split(".")[-1] if isinstance(attached, str) and attached else None,
            status=status,
            failures=int(failures) if isinstance(failures, (int, float)) else None,
            seconds=max(float(entry.get("execution_time") or 0.0), 0.0),
        ))
    return BuildResults(
        invocation_id=invocation_id,
        dbt_version=str(metadata.get("dbt_version") or "unknown"),
        started_at=started_at,
        finished_at=finished_at,
        tests=tests,
        models=models,
    )


def read_build(
    results_path: Path, manifest_path: Path | None = None, not_before: datetime | None = None,
) -> BuildResults:
    """Read and check the files. A manifest that cannot be read only
    costs the attached models; the results file must be sound."""
    results = _read_json(results_path, "results file")
    manifest = None
    if manifest_path is not None:
        try:
            manifest = _read_json(manifest_path, "manifest")
        except ResultsFileError as exc:
            log.warning("dbt_manifest_unread", reason=str(exc))
    build = parse_results(results, manifest)
    if not_before is not None and build.finished_at < not_before:
        raise ResultsFileError(
            f"the results file was written at {build.finished_at.isoformat()}, before this "
            f"build started at {not_before.isoformat()}; it is from an earlier build"
        )
    return build


_TABLES_EXIST = (
    "SELECT to_regclass('ops.dbt_builds') IS NOT NULL "
    "AND to_regclass('ops.dbt_test_results') IS NOT NULL"
)

_NEWEST_LOAD = "SELECT max(load_id) FROM grocery.store_daily_metrics"

_INSERT_BUILD = """
    INSERT INTO ops.dbt_builds (
        invocation_id, load_id, started_at, finished_at, status,
        tests_pass, tests_warn, tests_fail, tests_error, tests_skipped,
        models_ok, models_error, models_skipped, dbt_version)
    VALUES (
        :invocation_id, :load_id, :started_at, :finished_at, :status,
        :tests_pass, :tests_warn, :tests_fail, :tests_error, :tests_skipped,
        :models_ok, :models_error, :models_skipped, :dbt_version)
    ON CONFLICT (invocation_id) DO NOTHING
    RETURNING build_id"""

_INSERT_TEST = """
    INSERT INTO ops.dbt_test_results
        (build_id, test_id, test_name, model, status, failures, seconds)
    VALUES (:build_id, :test_id, :test_name, :model, :status, :failures, :seconds)"""

_PRUNE = f"""
    DELETE FROM ops.dbt_test_results
    WHERE build_id IN (
        SELECT build_id FROM ops.dbt_builds
        WHERE finished_at < now() - interval '{RETENTION_DAYS} days')"""


@dataclass(frozen=True)
class RecordOutcome:
    build_id: int | None
    already_recorded: bool
    pruned: int


def record_build(engine: Engine, build: BuildResults, load_id: int | None = None) -> RecordOutcome:
    """Write the build and its tests in one transaction, and prune test
    rows past the retention. None for build_id when already recorded."""
    with engine.begin() as conn:
        if not conn.execute(text(_TABLES_EXIST)).scalar_one():
            raise NotMigratedError(
                "ops.dbt_builds does not exist yet: run the migrations (revision 0007)"
            )
        if load_id is None:
            newest = conn.execute(text(_NEWEST_LOAD)).scalar_one()
            load_id = None if newest is None else int(newest)
        counts = build.test_counts
        row = conn.execute(text(_INSERT_BUILD), {
            "invocation_id": build.invocation_id,
            "load_id": load_id,
            "started_at": build.started_at,
            "finished_at": build.finished_at,
            "status": build.status,
            **{f"tests_{status}": counts[status] for status in TEST_STATUSES},
            "models_ok": build.models.get("ok", 0),
            "models_error": build.models.get("error", 0),
            "models_skipped": build.models.get("skipped", 0),
            "dbt_version": build.dbt_version,
        }).first()
        if row is None:
            return RecordOutcome(build_id=None, already_recorded=True, pruned=0)
        build_id = int(row[0])
        if build.tests:
            conn.execute(text(_INSERT_TEST), [
                {
                    "build_id": build_id, "test_id": t.test_id, "test_name": t.test_name,
                    "model": t.model, "status": t.status, "failures": t.failures,
                    "seconds": t.seconds,
                }
                for t in build.tests
            ])
        pruned = conn.execute(text(_PRUNE)).rowcount or 0
    return RecordOutcome(build_id=build_id, already_recorded=False, pruned=pruned)


def _aware_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("needs a time zone, such as 2026-12-19T04:07:00Z")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.dbt_results", description=(__doc__ or "").split("\n\n")[0],
    )
    sub = parser.add_subparsers(dest="command", required=True)
    record = sub.add_parser("record", help="record a dbt build from its run_results.json")
    record.add_argument("--results", type=Path, required=True, help="dbt's run_results.json")
    record.add_argument("--manifest", type=Path, help="dbt's manifest.json from the same build")
    record.add_argument("--load-id", type=int, help="newest landing load when the build started")
    record.add_argument("--not-before", type=_aware_time,
                        help="refuse a results file written before this time (ISO 8601 with zone)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging()
    try:
        build = read_build(args.results, args.manifest, args.not_before)
    except ResultsFileError as exc:
        log.error("dbt_results_not_recorded", reason=str(exc))
        return 1
    try:
        engine = create_db_engine(database_url_from_env())
    except DatabaseUrlError as exc:
        log.error("dbt_results_not_recorded", reason=str(exc))
        return 1
    try:
        outcome = record_build(engine, build, args.load_id)
    except NotMigratedError as exc:
        log.error("dbt_results_not_recorded", reason=str(exc))
        return 1
    except SQLAlchemyError as exc:
        log.error("dbt_results_not_recorded", reason=error_text(exc),
                  error_type=type(exc).__name__, sqlstate=sqlstate(exc))
        return 1
    finally:
        engine.dispose()
    counts = build.test_counts
    if outcome.already_recorded:
        log.info("dbt_results_already_recorded", invocation_id=build.invocation_id)
    else:
        log.info("dbt_results_recorded", build_id=outcome.build_id, status=build.status,
                 tests=len(build.tests), **{f"tests_{k}": v for k, v in counts.items()},
                 pruned_test_rows=outcome.pruned)
    return 0


if __name__ == "__main__":
    sys.exit(main())
