-- One row per store-day: the store's figures as landed (money and the
-- labor rate as exact decimals), its trailing 28-day average sales, and
-- the day's flag counts by severity (0 when none).
--
-- Incremental: each build deletes and rebuilds the dates a newer run has
-- written (macros/incremental_dates.sql), plus the 27 days after each,
-- whose trailing window includes the rebuilt date. Store names are not
-- stored here: a dimension change would leave old rows stale, so the
-- summaries join dim_store instead.
-- The rebuild pre-hook reads all three staging models:
-- depends_on: {{ ref('stg_store_daily_metrics') }}
-- depends_on: {{ ref('stg_department_daily_metrics') }}
-- depends_on: {{ ref('stg_anomaly_flags') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ prepare_date_rebuild(trailing_days=27) }}"
    )
}}

{{ store_day_rows(rebuild=true) }}
