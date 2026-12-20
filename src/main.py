import argparse
import logging
import sys
from typing import NamedTuple

import pandas as pd
from sqlalchemy import create_engine

from src.business_time import business_now
from src.config import (
    BLS_SERIES,
    BLS_START_YEAR,
    DATABASE_URL,
    ERS_CATEGORY_MAP,
    ERS_SERIES,
    ERS_START_YEAR,
    FRED_SERIES,
    SERIES_FREQUENCY,
    bootstrap_paths,
)

# The macro pipeline logs through stdlib logging; the grocery pipeline
# uses structlog directly. configure_logging() below wires the structlog
# stdlib bridge so both render the same way.
from src.db import error_text
from src.extract import (
    fetch_bls_data,
    fetch_ers_price_outlook,
    fetch_fred_data,
    missing_bls_series,
)
from src.load import (
    ensure_tables_exist,
    latest_observation_dates,
    upsert_dim_series,
    upsert_observations,
)
from src.marts import build_marts
from src.observability import configure_logging
from src.transform import (
    build_dim_series,
    combine_fact_tables,
    parse_bls_batch,
    parse_ers_csv,
    parse_fred_observations,
)

configure_logging()


def _log_source_failure(source: str, label: str, exc: Exception) -> None:
    logging.error(
        f"{source} failed for {label}: {error_text(exc)}",
        extra={
            "source": source.lower(),
            "series": label,
            "status": "failed",
            "error": error_text(exc),
            "error_type": type(exc).__name__,
        },
    )


def _fail(stage: str, exc: Exception) -> None:
    logging.error(
        f"Pipeline failed during {stage}: {error_text(exc)}",
        extra={
            "source": "pipeline",
            "stage": stage,
            "status": "failed",
            "error": error_text(exc),
            "error_type": type(exc).__name__,
        },
    )
    sys.exit(1)


class Extraction(NamedTuple):
    """What the fetch and parse step produced.

    ``frames`` are the parsed long-format frames; ``failures`` are
    ``(source, label)`` pairs for what could not be fetched or parsed,
    including series a BLS answer left out; ``answered`` maps every
    configured series_id that some source answered for to its source, so
    a series that was answered but yielded no rows can be told apart from
    one whose fetch failed.
    """

    frames: list[pd.DataFrame]
    failures: list[tuple[str, str]]
    answered: dict[str, str]


def extract_and_transform(fred_watermarks: dict[str, str]) -> Extraction:
    """Fetch and parse every source; one failure does not stop the others.

    An ERS file in a layout the parser does not know fails with the
    columns it held; one that parses but yields zero rows (every category
    renamed, say) counts as a failure too. A BLS answer that leaves out
    requested series is a partial failure: the series it holds are kept
    and each missing one is listed.
    """
    frames = []
    failures: list[tuple[str, str]] = []
    answered: dict[str, str] = {}

    for name, series_id in FRED_SERIES.items():
        try:
            data = fetch_fred_data(
                series_id, observation_start=fred_watermarks.get(series_id),
            )
            frames.append(parse_fred_observations(data, series_id, name))
            answered[series_id] = "FRED"
        except Exception as e:
            failures.append(("FRED", f"{name} ({series_id})"))
            _log_source_failure("FRED", f"{name} ({series_id})", e)

    try:
        bls_data = fetch_bls_data(BLS_SERIES, BLS_START_YEAR, business_now().year)
        frames.append(parse_bls_batch(bls_data, BLS_SERIES))
        missing = set(missing_bls_series(bls_data, list(BLS_SERIES.values())))
        for name, series_id in BLS_SERIES.items():
            if series_id in missing:
                failures.append(("BLS", f"{name} ({series_id}) missing from the batch answer"))
            else:
                answered[series_id] = "BLS"
    except Exception as e:
        failures.append(("BLS", "batch"))
        _log_source_failure("BLS", "batch", e)

    try:
        ers_frame = parse_ers_csv(fetch_ers_price_outlook(), ERS_CATEGORY_MAP, ERS_START_YEAR)
        if ers_frame.empty:
            raise ValueError("ERS price outlook parsed to zero rows")
        frames.append(ers_frame)
        answered.update({series_id: "ERS" for series_id in ERS_SERIES})
    except Exception as e:
        failures.append(("ERS", "price outlook"))
        _log_source_failure("ERS", "price outlook", e)

    return Extraction(frames, failures, answered)


def empty_series(extraction: Extraction) -> list[str]:
    """Configured series a source answered for that gave no rows."""
    loaded: set[str] = set()
    for frame in extraction.frames:
        loaded.update(frame["series_id"].unique())
    return sorted(sid for sid in extraction.answered if sid not in loaded)


def source_status(
    failures: list[tuple[str, str]], empty: list[str], answered: dict[str, str],
) -> dict[str, str]:
    """``ok``, ``degraded`` (part of the source is missing or empty) or
    ``failed`` (nothing from the source) for FRED, BLS and ERS."""
    status = {}
    for source in ("FRED", "BLS", "ERS"):
        if source not in answered.values():
            status[source] = "failed"
        elif any(s == source for s, _ in failures) or any(
            answered.get(sid) == source for sid in empty
        ):
            status[source] = "degraded"
        else:
            status[source] = "ok"
    return status


def run_pipeline(allow_empty: set[str] | frozenset[str] = frozenset()) -> None:
    """Extract, load and build the marts; exit 1 if anything failed.

    Sources that succeed are loaded even when another source fails, and
    the run then exits 1 with every failure listed, so a scheduler sees
    the failure and the healthy series are still current. A configured
    series that a source answered for but that gave no rows is named in
    the run summary as a warning and also exits 1, unless its series_id
    is in ``allow_empty``.
    """
    logging.info(
        "Starting Economic Data ETL Pipeline",
        extra={"source": "pipeline", "stage": "startup"},
    )

    bootstrap_paths()

    # The FRED watermark comes from what is already loaded, so a new or
    # empty database gets a full-history fetch.
    try:
        engine = create_engine(DATABASE_URL)
        ensure_tables_exist(engine)
        fred_watermarks = latest_observation_dates(engine, "FRED")
    except Exception as e:
        _fail("startup", e)

    frames, failures, answered = extract_and_transform(fred_watermarks)
    logging.info(
        "Extract and transform complete.",
        extra={
            "source": "pipeline",
            "stage": "extract",
            "frames": len(frames),
            "failures": len(failures),
        },
    )
    if not frames:
        _fail("extract", RuntimeError("every source failed; nothing to load"))

    try:
        fact_df = combine_fact_tables(frames, None)
        dim_df = build_dim_series(
            FRED_SERIES, BLS_SERIES, ers_series=ERS_SERIES, frequencies=SERIES_FREQUENCY,
        )
        # One transaction: if the marts fail, the new raw rows go too, so
        # the marts never sit behind raw.
        with engine.begin() as conn:
            obs_stats = upsert_observations(fact_df, conn)
            dim_stats = upsert_dim_series(dim_df, conn)
            mart_stats = build_marts(conn)
    except Exception as e:
        _fail("load", e)

    logging.info(
        f"Load complete: observations {obs_stats}, "
        f"dim_series {dim_stats}, marts {mart_stats}",
        extra={
            "source": "pipeline",
            "stage": "load",
            "status": "completed",
            "observations_stats": str(obs_stats),
            "dim_series_stats": str(dim_stats),
            "mart_stats": str(mart_stats),
        },
    )

    empty = empty_series(Extraction(frames, failures, answered))
    allowed = sorted(set(empty) & set(allow_empty))
    unexcused = [sid for sid in empty if sid not in allowed]
    labels = [f"{source} {label}" for source, label in failures]
    summary = {
        "source": "pipeline",
        "stage": "summary",
        "status": "failed" if failures or unexcused else "completed",
        "source_status": source_status(failures, unexcused, answered),
        "failed_sources": labels,
        "empty_series": empty,
        "allowed_empty": allowed,
    }
    if failures:
        logging.error(
            f"Pipeline finished with {len(failures)} failed source(s): {labels}"
            + (f"; configured series with no rows: {empty}" if empty else ""),
            extra=summary,
        )
    elif empty:
        logging.warning(
            f"Pipeline finished; configured series with no rows: {empty}"
            + (f" (allowed: {allowed})" if allowed else ""),
            extra=summary,
        )
    else:
        logging.info("Pipeline finished; every configured series has rows", extra=summary)

    if failures or unexcused:
        sys.exit(1)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.main",
        description="Fetch the FRED, BLS and ERS series, load them and rebuild the marts.",
    )
    parser.add_argument(
        "--allow-empty-series",
        action="append",
        default=[],
        metavar="SERIES_ID",
        help=(
            "A configured series_id that may yield no rows without failing the "
            "run (it is still named in the summary). Repeat for several."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_pipeline(allow_empty=frozenset(args.allow_empty_series))
    return 0


if __name__ == "__main__":
    sys.exit(main())
