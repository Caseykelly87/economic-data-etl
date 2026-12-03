import logging
import sys
from datetime import datetime

from sqlalchemy import create_engine

from src.config import (
    BLS_SERIES,
    BLS_START_YEAR,
    DATABASE_URL,
    ERS_CATEGORY_MAP,
    ERS_SERIES,
    ERS_START_YEAR,
    FRED_SERIES,
    bootstrap_paths,
)

# The macro pipeline logs through stdlib logging; the grocery pipeline
# uses structlog directly. configure_logging() below wires the structlog
# stdlib bridge so both render the same way.
from src.db import error_text
from src.extract import fetch_bls_data, fetch_ers_price_outlook, fetch_fred_data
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


def extract_and_transform(fred_watermarks: dict[str, str]):
    """Fetch and parse every source; one failure does not stop the others.

    Returns ``(frames, failures)``: the parsed long-format frames that
    succeeded, and ``(source, label)`` pairs for each that did not. An
    ERS file in a layout the parser does not know fails with the columns
    it held; one that parses but yields zero rows (every category renamed,
    say) counts as a failure too.
    """
    frames = []
    failures: list[tuple[str, str]] = []

    for name, series_id in FRED_SERIES.items():
        try:
            data = fetch_fred_data(
                series_id, observation_start=fred_watermarks.get(series_id),
            )
            frames.append(parse_fred_observations(data, series_id, name))
        except Exception as e:
            failures.append(("FRED", f"{name} ({series_id})"))
            _log_source_failure("FRED", f"{name} ({series_id})", e)

    try:
        bls_data = fetch_bls_data(BLS_SERIES, BLS_START_YEAR, datetime.now().year)
        frames.append(parse_bls_batch(bls_data, BLS_SERIES))
    except Exception as e:
        failures.append(("BLS", "batch"))
        _log_source_failure("BLS", "batch", e)

    try:
        ers_frame = parse_ers_csv(fetch_ers_price_outlook(), ERS_CATEGORY_MAP, ERS_START_YEAR)
        if ers_frame.empty:
            raise ValueError("ERS price outlook parsed to zero rows")
        frames.append(ers_frame)
    except Exception as e:
        failures.append(("ERS", "price outlook"))
        _log_source_failure("ERS", "price outlook", e)

    return frames, failures


def run_pipeline():
    """Extract, load and build the marts; exit 1 if anything failed.

    Sources that succeed are loaded even when another source fails, and
    the run then exits 1 with every failure listed, so a scheduler sees
    the failure and the healthy series are still current.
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

    frames, failures = extract_and_transform(fred_watermarks)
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
        dim_df = build_dim_series(FRED_SERIES, BLS_SERIES, ers_series=ERS_SERIES)
        obs_stats = upsert_observations(fact_df, engine)
        dim_stats = upsert_dim_series(dim_df, engine)
        mart_stats = build_marts(engine)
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

    if failures:
        labels = [f"{source} {label}" for source, label in failures]
        logging.error(
            f"Pipeline finished with {len(failures)} failed source(s): {labels}",
            extra={
                "source": "pipeline",
                "stage": "summary",
                "status": "failed",
                "failed_sources": labels,
            },
        )
        sys.exit(1)


if __name__ == "__main__":
    run_pipeline()
