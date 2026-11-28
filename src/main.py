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

# Macro pipeline uses stdlib logging rather than structlog. The grocery
# pipeline (sim_ingest.py, sim_transform.py, detect_*.py) uses structlog
# directly; the asymmetry is intentional. Configure_logging() below wires
# the structlog stdlib bridge so both pipelines share a single renderer.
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


def run_pipeline():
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
        logging.error(
            f"Pipeline failed opening the database: {e}",
            extra={
                "source": "pipeline",
                "stage": "startup",
                "status": "failed",
                "error": str(e),
                "error_type": type(e).__name__,
            },
        )
        sys.exit(1)

    # ------------------------------------------------------------------
    # Phase 1: Extract — fetch from APIs and persist raw JSON snapshots
    # ------------------------------------------------------------------
    try:
        fred_data = {}
        fred_failures: list[tuple[str, str, Exception]] = []
        for name, series_id in FRED_SERIES.items():
            try:
                fred_data[name] = fetch_fred_data(
                    series_id, observation_start=fred_watermarks.get(series_id),
                )
            except Exception as e:
                fred_failures.append((name, series_id, e))
                logging.error(
                    f"FRED fetch failed for {name} ({series_id}): {e}",
                    extra={
                        "source": "fred",
                        "series_name": name,
                        "series_id": series_id,
                        "status": "failed",
                        "error": str(e),
                        "error_type": type(e).__name__,
                    },
                )
        if fred_failures:
            failed_names = [name for name, _, _ in fred_failures]
            raise RuntimeError(
                f"FRED extraction failed for {len(fred_failures)} series: {failed_names}"
            )

        bls_data    = fetch_bls_data(BLS_SERIES, BLS_START_YEAR, datetime.now().year)
        ers_data    = fetch_ers_price_outlook()

    except Exception as e:
        logging.error(
            f"Pipeline failed during extraction: {e}",
            extra={
                "source": "pipeline",
                "stage": "extract",
                "status": "failed",
                "error": str(e),
                "error_type": type(e).__name__,
            },
        )
        sys.exit(1)

    logging.info(
        "Extraction complete.",
        extra={"source": "pipeline", "stage": "extract", "status": "completed"},
    )

    # ------------------------------------------------------------------
    # Phase 2: Transform — normalize raw dicts into tidy DataFrames
    # ------------------------------------------------------------------
    try:
        fred_frames = [
            parse_fred_observations(fred_data[name], series_id, name)
            for name, series_id in FRED_SERIES.items()
            if fred_data.get(name) is not None
        ]

        bls_frame    = parse_bls_batch(bls_data, BLS_SERIES)
        ers_frame = parse_ers_csv(ers_data, ERS_CATEGORY_MAP, ERS_START_YEAR)

        fact_df = combine_fact_tables(fred_frames, bls_frame, extra_frames=[ers_frame])
        dim_df  = build_dim_series(FRED_SERIES, BLS_SERIES, ers_series=ERS_SERIES)

    except Exception as e:
        logging.error(
            f"Pipeline failed during transform: {e}",
            extra={
                "source": "pipeline",
                "stage": "transform",
                "status": "failed",
                "error": str(e),
                "error_type": type(e).__name__,
            },
        )
        sys.exit(1)

    logging.info(
        "Transform complete.",
        extra={"source": "pipeline", "stage": "transform", "status": "completed"},
    )

    # ------------------------------------------------------------------
    # Phase 3: Load — upsert into raw, then build staging and the marts
    # ------------------------------------------------------------------
    try:
        obs_stats = upsert_observations(fact_df, engine)
        dim_stats = upsert_dim_series(dim_df, engine)
        mart_stats = build_marts(engine)

    except Exception as e:
        logging.error(
            f"Pipeline failed during load: {e}",
            extra={
                "source": "pipeline",
                "stage": "load",
                "status": "failed",
                "error": str(e),
                "error_type": type(e).__name__,
            },
        )
        sys.exit(1)

    logging.info(
        f"Pipeline complete — observations: {obs_stats}, "
        f"dim_series: {dim_stats}, marts: {mart_stats}",
        extra={
            "source": "pipeline",
            "stage": "load",
            "status": "completed",
            "observations_stats": str(obs_stats),
            "dim_series_stats": str(dim_stats),
            "mart_stats": str(mart_stats),
        },
    )


if __name__ == "__main__":
    run_pipeline()
