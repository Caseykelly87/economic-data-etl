-- One row per detection rule firing on a store-day, values as landed.
-- /summary/exceptions pages through it and the store summary lists a
-- store's flags from it.
--
-- Incremental: each build deletes and rebuilds the dates a newer run has
-- written. The dates come from all three landing tables, so a date loaded
-- again that no longer has any flag loses its old ones.
-- The rebuild pre-hook reads all three staging models:
-- depends_on: {{ ref('stg_store_daily_metrics') }}
-- depends_on: {{ ref('stg_department_daily_metrics') }}
-- depends_on: {{ ref('stg_anomaly_flags') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook="{{ prepare_date_rebuild() }}"
    )
}}

{{ exception_list_rows(rebuild=true) }}
