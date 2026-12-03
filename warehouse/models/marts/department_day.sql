-- One row per store, day and department after dropping exact duplicate
-- rows (source_row_count says how many landed rows each stands for), with
-- the margin in dollars: net_sales * gross_margin_pct, exact to six
-- decimals. Every department figure the API serves starts here.
--
-- Incremental: each build deletes and rebuilds the dates a newer run has
-- written (macros/incremental_dates.sql).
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

{{ department_day_rows(rebuild=true) }}
