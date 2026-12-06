-- One row per detection rule firing on a store-day, values as landed.
-- /summary/exceptions pages through it and the store summary lists a
-- store's flags from it.
--
-- Incremental: each build deletes and rebuilds the dates a newer run has
-- written. The dates come from all three landing tables, so a date loaded
-- again that no longer has any flag loses its old ones.
--
-- The landing load the table reflects is recorded once per build in
-- marts.mart_builds (macros/incremental_dates.sql), not on its rows, so
-- a build touches only the dates it rebuilds. That value is also the
-- watermark, so a load that brought no flags still moves it.
-- The rebuild pre-hook reads all three staging models:
-- depends_on: {{ ref('stg_store_daily_metrics') }}
-- depends_on: {{ ref('stg_department_daily_metrics') }}
-- depends_on: {{ ref('stg_anomaly_flags') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        on_schema_change='append_new_columns',
        pre_hook="{{ prepare_date_rebuild(watermark_from_builds=true) }}",
        post_hook="{{ record_mart_build(build_source_load_id()) }}"
    )
}}

{{ exception_list_rows(rebuild=true) }}
