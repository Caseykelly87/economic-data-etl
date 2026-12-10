"""Typed exceptions raised by the sim engine ingestion flow.

All exceptions inherit from :class:`SimIngestError` so callers can catch the
entire failure family with a single handler while still distinguishing the
schema-vs-reconciliation distinction when useful.
"""

from __future__ import annotations

from typing import Any


class SimIngestError(Exception):
    """Base class for every sim engine ingestion failure.

    Accepts a human-readable ``message`` and arbitrary keyword context
    (``path``, ``column``, ``store_id``, ``row_count``, ...) that is stored
    on the instance for programmatic inspection and echoed into ``str(exc)``
    so log output identifies the offending file or row without additional
    plumbing.
    """

    def __init__(self, message: str, **context: Any) -> None:
        self.message = message
        self.context = context
        super().__init__(self._format(message, context))

    @staticmethod
    def _format(message: str, context: dict[str, Any]) -> str:
        if not context:
            return message
        rendered = ", ".join(f"{k}={v!r}" for k, v in context.items())
        return f"{message} ({rendered})"


class SchemaValidationError(SimIngestError):
    """Raised when a source CSV fails structural validation.

    Covers: required columns missing from a ``store_summary.csv`` or
    ``dim_stores.csv`` header, unparseable field types, and referential
    violations such as a ``store_id`` in ``store_summary`` that is absent
    from ``dim_stores``.
    """


class ReconciliationError(SimIngestError):
    """Raised when row counts or file presence fail the reconciliation rule.

    Covers: a walked date directory missing its ``store_summary.csv``,
    no date directories found under ``daily/``, and a source file whose
    data line count differs from the number of rows loaded from it
    (rule ``row_count_matches_source`` in :mod:`src.sim_validate`).
    """


class DataQualityError(SimIngestError):
    """Raised when parsed sim records break a data quality rule.

    Always carries ``rule`` (the rule name from :mod:`src.sim_validate`)
    and ``path`` (the offending or expected file) in its context, so the
    log line names both.
    """


class DetectionError(Exception):
    """Base class for every exception-detection failure.

    Mirrors :class:`SimIngestError`'s message + ``**context`` pattern so
    detection callers get the same operator-friendly error formatting.
    """

    def __init__(self, message: str, **context: Any) -> None:
        self.message = message
        self.context = context
        super().__init__(self._format(message, context))

    @staticmethod
    def _format(message: str, context: dict[str, Any]) -> str:
        if not context:
            return message
        rendered = ", ".join(f"{k}={v!r}" for k, v in context.items())
        return f"{message} ({rendered})"


class DetectionConfigError(DetectionError):
    """Raised when a detection rules file fails validation.

    Covers: a required section is missing, ``bands_by_profile`` is not a
    mapping of profile names, or a rule's required keys are absent.
    """


class DetectionInputError(DetectionError):
    """Raised when input parquet or dim_stores fails structural checks.

    Covers: ``store_daily_metrics.parquet`` missing, unreadable, or
    missing a column from :data:`schemas.STORE_DAILY_METRICS_COLUMNS`;
    a ``store_id`` referenced in the metrics frame absent from
    ``dim_stores``; a store whose trade area profile has no band in the
    rules file.
    """


class DatabaseLoadError(Exception):
    """Raised when a grocery database load cannot go ahead.

    Covers: a load that would leave a hole in the loaded dates or start
    before them, ``run-daily`` against an empty database, and a canonical
    folder missing a file. Same message + ``**context`` pattern as the
    other pipeline errors.
    """

    def __init__(self, message: str, **context: Any) -> None:
        self.message = message
        self.context = context
        super().__init__(DetectionError._format(message, context))
