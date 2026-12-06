-- Everything /summary/departments and /summary/departments/{department_id}
-- show, in rows told apart by period_grain:
--
--   window  one row per department over all its rows: totals, store and
--           day counts, sales-weighted margin, average daily sales, share
--           of all departments, duplicates dropped, the all-department
--           data window and the number of stores that traded in it
--   period  recent, pop and yoy per department, from the all-department
--           data window (macros/comparison_periods.sql)
--   store   one row per department and store with a row, ranked by sales
--   day     one row per department and date with a row
--
-- Built on department_day, so exact duplicate landing rows count once.
-- Margin is weighted by sales: sum(net_sales * gross_margin_pct) /
-- sum(net_sales). Sums are exact; ratios and averages are rounded once
-- (macros/rounding.sql). The window rows keep the columns the API's
-- earlier reader of this mart selects (period_grain, period_end,
-- department_id, net_sales, transactions, units_sold,
-- gross_margin_dollars, store_count, exact_duplicate_rows_dropped).
-- Each build records the landing load it reflects in marts.mart_builds.
{{ config(post_hook="{{ record_mart_build_from_rows() }}") }}
{%- set no_window_columns -%}
        cast(null as bigint) as units_sold,
        cast(null as integer) as store_count,
        cast(null as integer) as days_with_sales,
        cast(null as double precision) as gross_margin_dollars,
        cast(null as double precision) as gross_margin_pct,
{%- endset -%}
{%- set no_window_tail -%}
        cast(null as integer) as exact_duplicate_rows_dropped,
        cast(null as date) as data_start,
        cast(null as date) as data_end,
        cast(null as integer) as total_stores
{%- endset %}

with department_days as (

    select
        date,
        store_id,
        department_id,
        net_sales,
        transactions,
        units_sold,
        gross_margin_dollars,
        source_row_count
    from {{ ref('department_day') }}

),

stores as (

    select
        store_id,
        store_name,
        trade_area_profile
    from {{ ref('dim_store') }}

),

data_window as (

    select
        min(date) as window_start,
        max(date) as window_end,
        sum(net_sales) as net_sales
    from department_days
    having count(*) > 0

),

by_department as (

    select
        department_id,
        min(date) as period_start,
        max(date) as period_end,
        sum(net_sales) as net_sales,
        sum(transactions) as transactions,
        sum(units_sold) as units_sold,
        count(distinct store_id) as store_count,
        count(distinct date) as days_with_sales,
        sum(gross_margin_dollars) as gross_margin_dollars,
        sum(source_row_count - 1) as exact_duplicate_rows_dropped
    from department_days
    group by department_id

),

window_section as (

    select
        'window' as period_grain,
        cast(null as text) as period,
        by_department.period_start,
        by_department.period_end,
        by_department.department_id,
        cast(null as date) as date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sort_order,
        {{ money('by_department.net_sales') }} as net_sales,
        by_department.transactions,
        by_department.units_sold,
        cast(by_department.store_count as integer) as store_count,
        cast(by_department.days_with_sales as integer) as days_with_sales,
        cast(by_department.gross_margin_dollars as double precision) as gross_margin_dollars,
        case
            when by_department.net_sales = 0 then null
            else {{ ratio('by_department.gross_margin_dollars / by_department.net_sales') }}
        end as gross_margin_pct,
        {{ money('by_department.net_sales / by_department.days_with_sales') }}
            as avg_daily_sales,
        {{ share('by_department.net_sales', 'data_window.net_sales') }} as revenue_share,
        cast(by_department.exact_duplicate_rows_dropped as integer)
            as exact_duplicate_rows_dropped,
        data_window.window_start as data_start,
        data_window.window_end as data_end,
        -- stores that traded in the window, not stores yet to open
        cast((select count(distinct store_id) from department_days) as integer)
            as total_stores
    from by_department
    cross join data_window

),

periods as (

    {{ comparison_periods('data_window') }}

),

period_totals as (

    select
        periods.period,
        coalesce(sum(department_days.net_sales), 0) as net_sales
    from periods
    left join department_days
        on department_days.date between periods.period_start and periods.period_end
    group by periods.period

),

department_periods as (

    select
        periods.period,
        periods.period_start,
        periods.period_end,
        by_department.department_id,
        coalesce(sum(department_days.net_sales), 0) as net_sales,
        coalesce(sum(department_days.transactions), 0) as transactions,
        count(distinct department_days.date) as days_with_sales
    from by_department
    cross join periods
    left join department_days
        on department_days.department_id = by_department.department_id
        and department_days.date between periods.period_start and periods.period_end
    group by periods.period, periods.period_start, periods.period_end, by_department.department_id

),

period_section as (

    select
        'period' as period_grain,
        department_periods.period,
        department_periods.period_start,
        department_periods.period_end,
        department_periods.department_id,
        cast(null as date) as date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sort_order,
        {{ money('department_periods.net_sales') }} as net_sales,
        department_periods.transactions,
        {{ no_window_columns }}
        case
            when department_periods.days_with_sales = 0 then 0.0
            else {{ money('department_periods.net_sales / department_periods.days_with_sales') }}
        end as avg_daily_sales,
        {{ share('department_periods.net_sales', 'period_totals.net_sales') }} as revenue_share,
        {{ no_window_tail }}
    from department_periods
    inner join period_totals
        on department_periods.period = period_totals.period

),

by_store as (

    select
        department_id,
        store_id,
        sum(net_sales) as net_sales,
        sum(transactions) as transactions
    from department_days
    group by department_id, store_id

),

store_section as (

    select
        'store' as period_grain,
        cast(null as text) as period,
        cast(null as date) as period_start,
        cast(null as date) as period_end,
        by_store.department_id,
        cast(null as date) as date,
        by_store.store_id,
        coalesce(stores.store_name, 'Store ' || by_store.store_id) as store_name,
        coalesce(stores.trade_area_profile, 'unknown') as trade_area_profile,
        cast(row_number() over (
            partition by by_store.department_id
            order by by_store.net_sales desc, by_store.store_id
        ) as integer) as sort_order,
        {{ money('by_store.net_sales') }} as net_sales,
        by_store.transactions,
        {{ no_window_columns }}
        cast(null as double precision) as avg_daily_sales,
        cast(null as double precision) as revenue_share,
        {{ no_window_tail }}
    from by_store
    left join stores
        on by_store.store_id = stores.store_id

),

day_section as (

    select
        'day' as period_grain,
        cast(null as text) as period,
        cast(null as date) as period_start,
        cast(null as date) as period_end,
        department_id,
        date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sort_order,
        {{ money('sum(net_sales)') }} as net_sales,
        cast(null as bigint) as transactions,
        {{ no_window_columns }}
        cast(null as double precision) as avg_daily_sales,
        cast(null as double precision) as revenue_share,
        {{ no_window_tail }}
    from department_days
    group by department_id, date

),

-- The landing load this mart reflects: what department_day was built
-- from. See macros/incremental_dates.sql.
build_source as (

    select max(load_id) as source_load_id from {{ ref('department_day') }}

),

sections as (

    select * from window_section
    union all
    select * from period_section
    union all
    select * from store_section
    union all
    select * from day_section

)

select
    cast(period_grain as text) as period_grain,
    period,
    period_start,
    period_end,
    department_id,
    date,
    store_id,
    store_name,
    trade_area_profile,
    sort_order,
    net_sales,
    cast(transactions as bigint) as transactions,
    cast(units_sold as bigint) as units_sold,
    store_count,
    days_with_sales,
    gross_margin_dollars,
    gross_margin_pct,
    avg_daily_sales,
    revenue_share,
    exact_duplicate_rows_dropped,
    data_start,
    data_end,
    total_stores,
    build_source.source_load_id
from sections
cross join build_source
