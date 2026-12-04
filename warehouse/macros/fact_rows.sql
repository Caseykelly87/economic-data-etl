{#
    The rows of the three incremental marts. Each model selects these
    with rebuild=true, which limits them to the dates being rebuilt; the
    singular test assert_incremental_marts_equal_a_full_rebuild selects
    them with rebuild=false (every date) and compares. One definition, so
    the test checks the incremental path and not a second copy of the SQL.
#}

{% macro store_day_rows(rebuild=false) -%}
    with store_days as (

        select
            sales_date,
            store_id,
            net_sales,
            transactions,
            avg_basket,
            labor_cost_pct,
            load_id
        from {{ ref('stg_store_daily_metrics') }}
        where {{ rebuild_filter('sales_date') if rebuild else 'true' }}

    ),

    -- The trailing window reads earlier dates that are not being
    -- rebuilt, so it joins to all of staging, not to store_days.
    trailing_window as (

        select
            store_days.sales_date,
            store_days.store_id,
            cast(round(avg(history.net_sales), 2) as numeric(14, 2)) as trailing_28d_avg_sales,
            count(*) as trailing_28d_days
        from store_days
        inner join {{ ref('stg_store_daily_metrics') }} as history
            on history.store_id = store_days.store_id
            and history.sales_date between store_days.sales_date - 27 and store_days.sales_date
        group by store_days.sales_date, store_days.store_id

    ),

    flag_counts as (

        select
            flag_date,
            store_id,
            count(*) as flag_count,
            count(*) filter (where severity_level = 'info') as info_count,
            count(*) filter (where severity_level = 'warning') as warning_count,
            count(*) filter (where severity_level = 'critical') as critical_count
        from {{ ref('stg_anomaly_flags') }}
        where {{ rebuild_filter('flag_date') if rebuild else 'true' }}
        group by flag_date, store_id

    )

    select
        store_days.sales_date as date,
        store_days.store_id,
        store_days.net_sales as total_sales,
        store_days.transactions as transaction_count,
        store_days.avg_basket as avg_basket_size,
        store_days.labor_cost_pct,
        trailing_window.trailing_28d_avg_sales,
        cast(trailing_window.trailing_28d_days as integer) as trailing_28d_days,
        trailing_window.trailing_28d_days = 28 as has_full_trailing_window,
        cast(coalesce(flag_counts.flag_count, 0) as integer) as flag_count,
        cast(coalesce(flag_counts.info_count, 0) as integer) as info_count,
        cast(coalesce(flag_counts.warning_count, 0) as integer) as warning_count,
        cast(coalesce(flag_counts.critical_count, 0) as integer) as critical_count,
        store_days.load_id
    from store_days
    inner join trailing_window
        on store_days.sales_date = trailing_window.sales_date
        and store_days.store_id = trailing_window.store_id
    left join flag_counts
        on store_days.sales_date = flag_counts.flag_date
        and store_days.store_id = flag_counts.store_id
{%- endmacro %}


{% macro department_day_rows(rebuild=false) -%}
    select
        sales_date as date,
        store_id,
        department_id,
        net_sales,
        transactions,
        units_sold,
        gross_margin_pct,
        cast(net_sales * gross_margin_pct as numeric(20, 6)) as gross_margin_dollars,
        source_row_count,
        load_id
    from {{ ref('stg_department_daily_metrics') }}
    where {{ rebuild_filter('sales_date') if rebuild else 'true' }}
{%- endmacro %}


{% macro exception_list_rows(rebuild=false) -%}
    select
        flag_date as date,
        store_id,
        rule_id,
        actual_value,
        expected_low,
        expected_high,
        distance_from_band,
        severity_score,
        severity_level,
        load_id,
        {{ build_source_load_id() if rebuild else landing_load_id() }} as source_load_id
    from {{ ref('stg_anomaly_flags') }}
    where {{ rebuild_filter('flag_date') if rebuild else 'true' }}
{%- endmacro %}
