"""Command-line entry point for the grocery database loads.

Subcommands
-----------
``load-canonical``
    Load the committed canonical parquet files (2024-01-01..2025-12-31)
    as they are. Seeds an empty database without running the sim.
``backfill --sim-output-root R --start D --end D``
    Ingest, validate, detect and write ``D..D`` from a sim output tree in
    one transaction.
``run-daily --sim-output-root R [--through D] [--with-macro]``
    Load every missing business date from the day after the last loaded
    date through ``--through`` (default: yesterday in America/Chicago),
    one transaction per date, stopping at the first failure.
``pending-dates [--through D]``
    Print, as one JSON line, the dates ``run-daily`` would load, so the
    caller can generate them with the sim first.
``redetect --start D --end D [--dry-run]``
    Detect the flags of ``D..D`` again from the rows in the database and
    rewrite the dates whose flags change (:mod:`src.redetect`), for
    example after a change to the rules. Never run by the daily job; it
    is started on purpose. Prints, as one JSON line, the flag counts per
    rule before and after. With ``--dry-run`` nothing is kept: the run
    row and every change are rolled back.

Every subcommand reads ``DATABASE_URL`` (see :mod:`src.db`) and every
load records itself in ``ops.pipeline_runs``. ``--with-macro`` runs the
macro refresh (``python -m src.main``) after the grocery load and
records its outcome in the run row's ``macro_status`` without letting it
change the exit code.

``backfill`` and ``run-daily`` take ``--trigger NAME``, or read
``KS_RUN_TRIGGER`` when the argument is absent or blank: what started
the run. The daily job sends ``cloud-scheduler``, ``github-schedule``,
``manual`` or ``compose-rehearsal``.
It is written to the run row's ``trigger`` column when the run starts
and appears in the ``run_started`` and ``run_finished`` log events. An
empty value means no trigger; anything but 1 to 32 lower-case letters,
digits, hyphens or underscores is a usage error (exit 2).

Exit codes
----------
0
    Success, including "nothing to load".
1
    A pipeline or database error, or another load already running; one
    log event names it. Dates committed before the failure stay loaded.
    Any other exception closes the run row as failed and is raised.
2
    Usage error (argparse).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable

import structlog
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from src.business_time import BUSINESS_TIMEZONE
from src.db import (
    DatabaseUrlError,
    create_db_engine,
    database_url_from_env,
    error_text,
    sqlstate,
)
from src.detect_rules import load_rules_config, rules_path_for_chain
from src.exceptions import DatabaseLoadError, DetectionError, SimIngestError
from src.grocery_load import (
    CANONICAL_CHAIN_ID,
    LoadCounts,
    RunInProgressError,
    check_trigger,
    finish_run,
    load_canonical,
    load_sim_range,
    loaded_chain_id,
    loaded_date_bounds,
    record_run_progress,
    refresh_dim_stores,
    run_lock,
    start_run,
    take_load_lock,
)
from src.observability import configure_logging
from src.redetect import RedetectReport, redetect_window
from src.sim_ingest import date_range, load_chain_identity

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CANONICAL_DIR = REPO_ROOT / "data" / "processed" / "canonical"
MACRO_TIMEOUT_SECONDS = 900
# What started a run, when --trigger is absent or blank.
TRIGGER_ENV_VAR = "KS_RUN_TRIGGER"

# Errors a load reports as a failed run (exit 1) rather than a traceback.
LOAD_ERRORS: tuple[type[Exception], ...] = (
    SimIngestError, DetectionError, DatabaseLoadError, SQLAlchemyError, DatabaseUrlError,
)

log = structlog.get_logger(__name__)


def yesterday_in_business_timezone(now: datetime | None = None) -> date:
    """The day before today's date in America/Chicago."""
    current = (now or datetime.now(BUSINESS_TIMEZONE)).astimezone(BUSINESS_TIMEZONE)
    return current.date() - timedelta(days=1)


@dataclass
class RunOutcome:
    run_id: int
    status: str
    date_from: date | None
    date_to: date | None
    counts: LoadCounts
    detail: str | None


@dataclass
class WorkResult:
    """What a load did: the dates it committed, its rows, and the error
    that stopped it, if any."""

    date_from: date | None = None
    date_to: date | None = None
    counts: LoadCounts = field(default_factory=LoadCounts)
    detail: str | None = None
    error: Exception | None = None
    chain_id: str | None = None


def pending_dates(engine: Engine, through: date) -> list[date]:
    """Dates from the day after the last loaded one through ``through``.

    Raises :class:`DatabaseLoadError` on an empty database: the first
    load is ``load-canonical`` or ``backfill``, which say where to start.
    """
    with engine.connect() as conn:
        _, last = loaded_date_bounds(conn)
    if last is None:
        raise DatabaseLoadError(
            "no grocery dates are loaded; run load-canonical or backfill first",
        )
    first = last + timedelta(days=1)
    return date_range(first, through) if first <= through else []


def resolve_trigger(argument: str | None) -> str | None:
    """The run's trigger: ``argument`` unless it is absent or blank, then
    ``KS_RUN_TRIGGER``.

    An empty or blank value in both means no trigger (a workflow input
    left empty). Whichever value is used must pass
    :func:`src.grocery_load.check_trigger`, or :class:`ValueError` is
    raised.
    """
    value = (argument or "").strip() or os.environ.get(TRIGGER_ENV_VAR, "").strip()
    return check_trigger(value or None)


def _chain_rules(sim_output_root: Path, rules_path: Path | None) -> tuple[str | None, dict]:
    """The chain the sim tree was generated for, and the rules to judge
    it by: ``rules_path`` when given, else the chain's own rules file if
    it has one (:func:`src.detect_rules.rules_path_for_chain`)."""
    chain_id = load_chain_identity(sim_output_root).chain_id
    path = rules_path or rules_path_for_chain(chain_id)
    log.info("detection_rules", chain_id=chain_id, rules_path=str(path))
    return chain_id, load_rules_config(path)


def run_macro_refresh() -> str:
    """Run ``python -m src.main`` and return ``succeeded`` or ``failed``."""
    try:
        result = subprocess.run(
            [sys.executable, "-m", "src.main"],
            cwd=REPO_ROOT, timeout=MACRO_TIMEOUT_SECONDS, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        log.error("macro_refresh_failed", error=str(exc), error_type=type(exc).__name__)
        return "failed"
    status = "succeeded" if result.returncode == 0 else "failed"
    log.info("macro_refresh_finished", macro_status=status, exit_code=result.returncode)
    return status


def _run(
    engine: Engine,
    work: Callable[[int, WorkResult], None],
    *,
    with_macro: bool,
    macro_runner: Callable[[], str],
    trigger: str | None = None,
) -> RunOutcome:
    """Record a run around ``work`` and close it with its outcome.

    ``work`` gets the run id and a :class:`WorkResult` it fills in as it
    commits. A load error, raised or set on the result, marks the run
    failed with the error in ``detail``; the macro refresh still runs
    when asked, and its outcome never changes the run's grocery status.
    Before the macro refresh the row is given the committed dates, rows
    and chain, so a process killed during it leaves a row that says what
    was loaded. Anything else that ends the run (an unexpected exception,
    Ctrl-C, a cancelled job, in the load or in the macro refresh) closes
    the row as failed, with the dates already committed, and is then
    raised again. The whole run holds the run lock, so a second command
    started meanwhile stops at once. ``trigger`` is written with the run
    row when it starts.
    """
    with run_lock(engine):
        run_id = start_run(engine, trigger=trigger)
        log.info("run_started", run_id=run_id, trigger=trigger)
        result = WorkResult()
        stage = "load"
        try:
            try:
                work(run_id, result)
            except LOAD_ERRORS as exc:
                result.error = exc
            status = "succeeded"
            detail = result.detail
            if result.error is not None:
                status = "failed"
                message = error_text(result.error)
                detail = f"{detail}: {message}" if detail else message
                log.error(
                    "grocery_load_failed", run_id=run_id, error=message,
                    error_type=type(result.error).__name__, sqlstate=sqlstate(result.error),
                )
            macro_status = "skipped"
            if with_macro:
                record_run_progress(
                    engine, run_id, date_from=result.date_from, date_to=result.date_to,
                    counts=result.counts, chain_id=result.chain_id,
                )
                stage = "macro refresh"
                macro_status = macro_runner()
        except BaseException as exc:
            _close_interrupted_run(engine, run_id, result, exc, stage=stage)
            raise
        finish_run(
            engine, run_id, status=status, date_from=result.date_from,
            date_to=result.date_to, counts=result.counts, macro_status=macro_status,
            detail=detail, chain_id=result.chain_id,
        )
    counts = result.counts
    log.info(
        "run_finished", run_id=run_id, status=status, macro_status=macro_status,
        trigger=trigger, chain_id=result.chain_id,
        business_date_from=result.date_from.isoformat() if result.date_from else None,
        business_date_to=result.date_to.isoformat() if result.date_to else None,
        rows_store=counts.store, rows_department=counts.department, rows_flags=counts.flags,
    )
    return RunOutcome(run_id, status, result.date_from, result.date_to, counts, detail)


def _close_interrupted_run(
    engine: Engine, run_id: int, result: WorkResult, exc: BaseException,
    *, stage: str = "load",
) -> None:
    """Best effort: mark the run failed on the way out of an unexpected end.

    ``stage`` (``load`` or ``macro refresh``) is where it ended; after the
    load, the dates in the row are committed. If the database cannot be
    reached either, the row stays ``running`` and the next run closes it
    as ``abandoned``.
    """
    detail = f"interrupted by {type(exc).__name__}"
    if stage != "load":
        detail += f" during the {stage}"
    log.error("run_interrupted", run_id=run_id, error_type=type(exc).__name__, stage=stage)
    try:
        finish_run(
            engine, run_id, status="failed", date_from=result.date_from,
            date_to=result.date_to, counts=result.counts, macro_status="skipped",
            detail=detail, chain_id=result.chain_id,
        )
    except Exception as close_exc:  # noqa: BLE001 - the original error is what matters
        log.error("run_close_failed", run_id=run_id, error_type=type(close_exc).__name__)


def run_daily(
    engine: Engine,
    sim_output_root: Path,
    through: date,
    *,
    rules_path: Path | None = None,
    with_macro: bool = False,
    macro_runner: Callable[[], str] = run_macro_refresh,
    trigger: str | None = None,
) -> RunOutcome:
    """Gap-fill: load each missing date through ``through``, one
    transaction per date, stopping at the first failure. Dates committed
    before the failure stay loaded and are recorded in the run row.

    With no date to load, the store dimension is still refreshed from the
    sim output's ``dimensions/dim_stores.csv`` when its ``manifest.json``
    names a chain (the sim's ``init`` writes both). The run records that
    chain, and a chain other than the database's fails the run as it
    would a load. Output that names no chain, or has no store file, is
    not used, and the run's detail says why."""

    def work(run_id: int, result: WorkResult) -> None:
        dates = pending_dates(engine, through)
        if not dates:
            result.detail = f"up to date through {through.isoformat()}"
            reason = None
            if not (Path(sim_output_root) / "dimensions" / "dim_stores.csv").is_file():
                reason = "no dimensions/dim_stores.csv"
            else:
                chain_id = load_chain_identity(sim_output_root).chain_id
                if chain_id is None:
                    reason = "the sim output names no chain"
                else:
                    # Recorded before the check, so a refused run names
                    # the chain it was given, as a refused load does.
                    result.chain_id = chain_id
                    stores = refresh_dim_stores(engine, sim_output_root, chain_id)
                    result.detail += f"; dim_stores refreshed ({stores} stores)"
            if reason is not None:
                log.warning(
                    "dim_stores_not_refreshed", sim_output_root=str(sim_output_root),
                    reason=reason,
                )
                result.detail += f"; dim_stores not refreshed: {reason}"
            return
        result.chain_id, rules = _chain_rules(sim_output_root, rules_path)
        for d in dates:
            try:
                result.counts += load_sim_range(
                    engine, run_id, sim_output_root, d, d, rules, chain_id=result.chain_id,
                )
            except LOAD_ERRORS as exc:
                result.detail = f"stopped at {d.isoformat()}"
                result.error = exc
                return
            result.date_from = result.date_from or d
            result.date_to = d

    return _run(
        engine, work, with_macro=with_macro, macro_runner=macro_runner, trigger=trigger,
    )


def backfill(
    engine: Engine,
    sim_output_root: Path,
    start: date,
    end: date,
    *,
    rules_path: Path | None = None,
    with_macro: bool = False,
    macro_runner: Callable[[], str] = run_macro_refresh,
    trigger: str | None = None,
) -> RunOutcome:
    """Load ``start..end`` from a sim output tree in one transaction."""

    def work(run_id: int, result: WorkResult) -> None:
        result.chain_id, rules = _chain_rules(sim_output_root, rules_path)
        result.counts = load_sim_range(
            engine, run_id, sim_output_root, start, end, rules, chain_id=result.chain_id,
        )
        result.date_from, result.date_to = start, end
        if result.counts.redetected.dates:
            result.detail = result.counts.redetected.describe()

    return _run(
        engine, work, with_macro=with_macro, macro_runner=macro_runner, trigger=trigger,
    )


def load_canonical_files(
    engine: Engine,
    canonical_dir: Path = DEFAULT_CANONICAL_DIR,
    *,
    with_macro: bool = False,
    macro_runner: Callable[[], str] = run_macro_refresh,
) -> RunOutcome:
    """Load the committed canonical files in one transaction."""

    def work(run_id: int, result: WorkResult) -> None:
        result.chain_id = CANONICAL_CHAIN_ID
        result.date_from, result.date_to, result.counts = load_canonical(
            engine, run_id, canonical_dir,
        )
        result.detail = "canonical files"

    return _run(engine, work, with_macro=with_macro, macro_runner=macro_runner)


def _rules_for_database(engine: Engine, rules_path: Path | None) -> tuple[str | None, dict]:
    """The chain the database holds, and the rules to judge it by:
    ``rules_path`` when given, else the chain's own rules file."""
    with engine.connect() as conn:
        chain_id = loaded_chain_id(conn)
    path = rules_path or rules_path_for_chain(chain_id)
    log.info("detection_rules", chain_id=chain_id, rules_path=str(path))
    return chain_id, load_rules_config(path)


def redetect(
    engine: Engine,
    start: date,
    end: date,
    *,
    rules_path: Path | None = None,
    trigger: str | None = None,
) -> tuple[RunOutcome, RedetectReport | None]:
    """Detect ``start..end`` again and keep the result, as a recorded run.

    The run row names the range and the changes in ``detail`` and the
    flag rows written in ``rows_flags``; its business dates stay empty,
    because no store or department row was loaded.
    """
    reports: list[RedetectReport] = []

    def work(run_id: int, result: WorkResult) -> None:
        result.chain_id, rules = _rules_for_database(engine, rules_path)
        with engine.begin() as conn:
            take_load_lock(conn)
            report = redetect_window(conn, run_id, start, end, rules, result.chain_id)
        reports.append(report)
        result.counts.flags = report.flags_written
        result.counts.redetected = report.counts
        result.detail = (
            f"redetect {start.isoformat()}..{end.isoformat()}: "
            f"{report.counts.dates} date(s) changed, {report.counts.flags_added} flag(s) "
            f"added, {report.counts.flags_removed} removed"
        )

    outcome = _run(engine, work, with_macro=False, macro_runner=run_macro_refresh,
                   trigger=trigger)
    return outcome, (reports[0] if reports else None)


def redetect_dry_run(
    engine: Engine, start: date, end: date, *, rules_path: Path | None = None,
) -> RedetectReport:
    """What :func:`redetect` would change, with nothing kept: the run row
    and every change are made inside one transaction that is rolled back.
    Holds the run lock like any command."""
    chain_id, rules = _rules_for_database(engine, rules_path)
    with run_lock(engine):
        with engine.connect() as conn:
            transaction = conn.begin()
            try:
                take_load_lock(conn)
                run_id = conn.execute(text(
                    "INSERT INTO ops.pipeline_runs (started_at, status) "
                    "VALUES (now(), 'running') RETURNING run_id"
                )).scalar_one()
                return redetect_window(conn, int(run_id), start, end, rules, chain_id)
            finally:
                transaction.rollback()


def _iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a YYYY-MM-DD date: {value!r}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="grocery_cli",
        description="Load the grocery pipeline's output into Postgres (DATABASE_URL).",
    )
    parser.add_argument("--verbose", action="store_true", help="Enable DEBUG-level logging.")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_rules(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--rules-path", type=Path, default=None,
            help=(
                "Detection rules YAML (default: the chain's own, "
                "config/chains/<chain>/detection_rules.yaml, when the sim "
                "output names a chain that has one; else config/detection_rules.yaml)."
            ),
        )

    def add_trigger(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--trigger", default=None, metavar="NAME",
            help=(
                "What started this run, recorded in ops.pipeline_runs.trigger "
                f"(default: ${TRIGGER_ENV_VAR}; empty means none). 1 to 32 lower-case "
                "letters, digits, hyphens or underscores."
            ),
        )

    def add_macro(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--with-macro", action="store_true",
            help=(
                "After the grocery load, run the macro refresh (python -m src.main) "
                "and record macro_status. Its failure does not change the exit code."
            ),
        )

    canonical = sub.add_parser("load-canonical", help="Load the committed canonical files.")
    canonical.add_argument(
        "--canonical-dir", type=Path, default=DEFAULT_CANONICAL_DIR,
        help="Folder holding the canonical parquet files.",
    )
    add_macro(canonical)

    bf = sub.add_parser("backfill", help="Load a date range from a sim output tree.")
    bf.add_argument("--sim-output-root", type=Path, required=True)
    bf.add_argument("--start", type=_iso_date, required=True)
    bf.add_argument("--end", type=_iso_date, required=True)
    add_rules(bf)
    add_macro(bf)
    add_trigger(bf)

    daily = sub.add_parser("run-daily", help="Load every missing date through --through.")
    daily.add_argument("--sim-output-root", type=Path, required=True)
    daily.add_argument(
        "--through", type=_iso_date, default=None,
        help="Last business date to load (default: yesterday in America/Chicago).",
    )
    add_rules(daily)
    add_macro(daily)
    add_trigger(daily)

    pending = sub.add_parser("pending-dates", help="Print the dates run-daily would load.")
    pending.add_argument("--through", type=_iso_date, default=None)

    again = sub.add_parser(
        "redetect", help="Detect a loaded date range again from the database.",
    )
    again.add_argument("--start", type=_iso_date, required=True)
    again.add_argument("--end", type=_iso_date, required=True)
    again.add_argument(
        "--dry-run", action="store_true",
        help="Print what would change and keep nothing.",
    )
    add_rules(again)
    add_trigger(again)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command in ("backfill", "redetect") and args.end < args.start:
        parser.error("--end is before --start")
    trigger = None
    if args.command in ("backfill", "run-daily", "redetect"):
        source = "--trigger" if (args.trigger or "").strip() else TRIGGER_ENV_VAR
        try:
            trigger = resolve_trigger(args.trigger)
        except ValueError as exc:
            parser.error(f"{source}: {exc}")
    if args.verbose:
        os.environ["LOG_LEVEL"] = "debug"
    configure_logging()

    try:
        engine = create_db_engine(database_url_from_env())
    except DatabaseUrlError as exc:
        log.error("database_config_failed", error=str(exc))
        return 1

    try:
        if args.command == "pending-dates":
            through = args.through or yesterday_in_business_timezone()
            try:
                dates = pending_dates(engine, through)
            except LOAD_ERRORS as exc:
                log.error(
                    "pending_dates_failed", error=error_text(exc),
                    error_type=type(exc).__name__, sqlstate=sqlstate(exc),
                )
                return 1
            print(json.dumps({
                "start": dates[0].isoformat() if dates else None,
                "end": dates[-1].isoformat() if dates else None,
                "days": len(dates),
            }))
            return 0

        if args.command == "redetect" and args.dry_run:
            try:
                report = redetect_dry_run(
                    engine, args.start, args.end, rules_path=args.rules_path,
                )
            except RunInProgressError:
                log.error("run_in_progress", detail="another grocery load holds the run lock")
                return 1
            except LOAD_ERRORS as exc:
                log.error(
                    "redetect_failed", error=error_text(exc),
                    error_type=type(exc).__name__, sqlstate=sqlstate(exc),
                )
                return 1
            print(json.dumps({**report.as_dict(), "dry_run": True}))
            return 0

        try:
            if args.command == "load-canonical":
                outcome = load_canonical_files(
                    engine, args.canonical_dir, with_macro=args.with_macro,
                )
            elif args.command == "backfill":
                outcome = backfill(
                    engine, args.sim_output_root, args.start, args.end,
                    rules_path=args.rules_path, with_macro=args.with_macro,
                    trigger=trigger,
                )
            elif args.command == "redetect":
                outcome, kept = redetect(
                    engine, args.start, args.end, rules_path=args.rules_path, trigger=trigger,
                )
                if kept is not None:
                    print(json.dumps({**kept.as_dict(), "dry_run": False}))
            else:
                through = args.through or yesterday_in_business_timezone()
                outcome = run_daily(
                    engine, args.sim_output_root, through,
                    rules_path=args.rules_path, with_macro=args.with_macro,
                    trigger=trigger,
                )
        except RunInProgressError:
            log.error("run_in_progress", detail="another grocery load holds the run lock")
            return 1
        except SQLAlchemyError as exc:
            # The run row itself could not be written (database down,
            # migrations not applied).
            log.error(
                "run_bookkeeping_failed", error=error_text(exc),
                error_type=type(exc).__name__, sqlstate=sqlstate(exc),
            )
            return 1
        return 0 if outcome.status == "succeeded" else 1
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
