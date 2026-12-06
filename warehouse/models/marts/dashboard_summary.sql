-- Everything /summary/dashboard shows, one row per figure group, told
-- apart by section:
--
--   window      one row: the store data window, totals, severity counts
--   period      recent, pop and yoy (macros/comparison_periods.sql)
--   day         one row per date: chain sales and transactions
--   store       one row per store with sales, ranked by sales
--   trade_area  one row per trade area profile with store data: its
--               stores open on the window's last day, its sales, and its
--               sales per store, each day's sales shared among the stores
--               of the profile open that day
--
-- The window and period rows also count store-days (store rows), the
-- denominator of a flag rate when stores open and close.
--
-- Every figure is final: sums are exact decimals, averages and ratios are
-- rounded once (macros/rounding.sql). Flags count only inside the store
-- data window. With no store rows the mart is empty. Rebuilt in full on
-- every run from the daily marts; it holds about one row per day.
-- Each build records the landing load it reflects in marts.mart_builds.
{{ config(post_hook="{{ record_mart_build_from_rows() }}") }}
with store_days as (

    select
        date,
        store_id,
        total_sales,
        transaction_count,
        labor_cost_pct
    from {{ ref('store_day') }}

),

stores as (

    select
        store_id,
        store_name,
        trade_area_profile,
        open_date,
        close_date
    from {{ ref('dim_store') }}

),

data_window as (

    select
        min(date) as window_start,
        max(date) as window_end
    from store_days
    having count(*) > 0

),

window_flags as (

    select
        flags.date,
        flags.store_id,
        flags.severity_level
    from {{ ref('exception_list') }} as flags
    inner join data_window
        on flags.date between data_window.window_start and data_window.window_end

),

periods as (

    {{ comparison_periods('data_window') }}

),

window_section as (

    select
        'window' as section,
        cast(null as text) as period,
        data_window.window_start as period_start,
        data_window.window_end as period_end,
        cast(null as date) as date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sort_order,
        cast(null as integer) as store_count,
        {{ money('totals.total_sales') }} as total_sales,
        totals.total_transactions,
        {{ ratio('totals.avg_labor_cost_pct') }} as avg_labor_cost_pct,
        cast(null as double precision) as avg_sales_per_store,
        flag_totals.exception_count,
        flag_totals.info_count,
        flag_totals.warning_count,
        flag_totals.critical_count,
        totals.store_days
    from data_window
    cross join (
        select
            sum(total_sales) as total_sales,
            sum(transaction_count) as total_transactions,
            avg(labor_cost_pct) as avg_labor_cost_pct,
            count(*) as store_days
        from store_days
    ) as totals
    cross join (
        select
            count(*) as exception_count,
            count(*) filter (where severity_level = 'info') as info_count,
            count(*) filter (where severity_level = 'warning') as warning_count,
            count(*) filter (where severity_level = 'critical') as critical_count
        from window_flags
    ) as flag_totals

),

period_sales as (

    select
        periods.period,
        periods.period_start,
        periods.period_end,
        coalesce(sum(store_days.total_sales), 0) as total_sales,
        coalesce(sum(store_days.transaction_count), 0) as total_transactions,
        avg(store_days.labor_cost_pct) as avg_labor_cost_pct,
        count(store_days.date) as store_days
    from periods
    left join store_days
        on store_days.date between periods.period_start and periods.period_end
    group by periods.period, periods.period_start, periods.period_end

),

period_flags as (

    select
        periods.period,
        count(window_flags.date) as exception_count
    from periods
    left join window_flags
        on window_flags.date between periods.period_start and periods.period_end
    group by periods.period

),

period_section as (

    select
        'period' as section,
        period_sales.period,
        period_sales.period_start,
        period_sales.period_end,
        cast(null as date) as date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sort_order,
        cast(null as integer) as store_count,
        {{ money('period_sales.total_sales') }} as total_sales,
        period_sales.total_transactions,
        {{ ratio('period_sales.avg_labor_cost_pct') }} as avg_labor_cost_pct,
        cast(null as double precision) as avg_sales_per_store,
        period_flags.exception_count,
        cast(null as bigint) as info_count,
        cast(null as bigint) as warning_count,
        cast(null as bigint) as critical_count,
        period_sales.store_days
    from period_sales
    inner join period_flags
        on period_sales.period = period_flags.period

),

day_section as (

    select
        'day' as section,
        cast(null as text) as period,
        cast(null as date) as period_start,
        cast(null as date) as period_end,
        date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sort_order,
        cast(null as integer) as store_count,
        {{ money('sum(total_sales)') }} as total_sales,
        sum(transaction_count) as total_transactions,
        cast(null as double precision) as avg_labor_cost_pct,
        cast(null as double precision) as avg_sales_per_store,
        cast(null as bigint) as exception_count,
        cast(null as bigint) as info_count,
        cast(null as bigint) as warning_count,
        cast(null as bigint) as critical_count,
        cast(null as bigint) as store_days
    from store_days
    group by date

),

store_sales as (

    select
        store_id,
        sum(total_sales) as total_sales
    from store_days
    group by store_id

),

store_section as (

    select
        'store' as section,
        cast(null as text) as period,
        cast(null as date) as period_start,
        cast(null as date) as period_end,
        cast(null as date) as date,
        store_sales.store_id,
        coalesce(stores.store_name, 'Store ' || store_sales.store_id) as store_name,
        cast(null as text) as trade_area_profile,
        cast(row_number() over (
            order by store_sales.total_sales desc, store_sales.store_id
        ) as integer) as sort_order,
        cast(null as integer) as store_count,
        {{ money('store_sales.total_sales') }} as total_sales,
        cast(null as bigint) as total_transactions,
        cast(null as double precision) as avg_labor_cost_pct,
        cast(null as double precision) as avg_sales_per_store,
        cast(null as bigint) as exception_count,
        cast(null as bigint) as info_count,
        cast(null as bigint) as warning_count,
        cast(null as bigint) as critical_count,
        cast(null as bigint) as store_days
    from store_sales
    left join stores
        on store_sales.store_id = stores.store_id

),

-- Stores of each profile open on the window's last day.
trade_area_open as (

    select
        stores.trade_area_profile,
        count(*) as store_count
    from stores
    cross join data_window
    where stores.open_date <= data_window.window_end
        and (stores.close_date is null or stores.close_date > data_window.window_end)
    group by stores.trade_area_profile

),

-- Each profile's sales per day and the stores of it that traded that day.
trade_area_days as (

    select
        stores.trade_area_profile,
        store_days.date,
        sum(store_days.total_sales) as total_sales,
        count(*) as stores_open
    from store_days
    inner join stores
        on store_days.store_id = stores.store_id
    group by stores.trade_area_profile, store_days.date

),

-- Sales per store: each day's sales shared among the stores open that
-- day, summed over the window. With the same stores open every day this
-- is the profile's sales divided by its store count; a store that opened
-- part-way through counts only on the days it traded.
trade_area_sales as (

    select
        trade_area_profile,
        sum(total_sales) as total_sales,
        sum(total_sales / stores_open) as sales_per_store
    from trade_area_days
    group by trade_area_profile

),

trade_area_flags as (

    select
        stores.trade_area_profile,
        count(*) as exception_count
    from window_flags
    inner join stores
        on window_flags.store_id = stores.store_id
    group by stores.trade_area_profile

),

trade_area_section as (

    select
        'trade_area' as section,
        cast(null as text) as period,
        cast(null as date) as period_start,
        cast(null as date) as period_end,
        cast(null as date) as date,
        cast(null as integer) as store_id,
        cast(null as text) as store_name,
        sales.trade_area_profile,
        -- the profiles file's display order (seed trade_area_profiles),
        -- then any profile it does not list, alphabetically
        cast(row_number() over (
            order by profiles.display_order nulls last, sales.trade_area_profile
        ) as integer) as sort_order,
        cast(coalesce(open_stores.store_count, 0) as integer) as store_count,
        {{ money('sales.total_sales') }} as total_sales,
        cast(null as bigint) as total_transactions,
        cast(null as double precision) as avg_labor_cost_pct,
        {{ money('sales.sales_per_store') }} as avg_sales_per_store,
        coalesce(flags.exception_count, 0) as exception_count,
        cast(null as bigint) as info_count,
        cast(null as bigint) as warning_count,
        cast(null as bigint) as critical_count,
        cast(null as bigint) as store_days
    from trade_area_sales as sales
    left join trade_area_open as open_stores
        on sales.trade_area_profile = open_stores.trade_area_profile
    left join trade_area_flags as flags
        on sales.trade_area_profile = flags.trade_area_profile
    left join {{ ref('trade_area_profiles') }} as profiles
        on sales.trade_area_profile = profiles.trade_area_profile

),

-- The landing load this mart reflects: the oldest of what its inputs were
-- built from (least ignores an empty input), so an input that was not
-- rebuilt shows as a lower value. exception_list records its load in
-- marts.mart_builds. See macros/incremental_dates.sql.
build_source as (

    select least(
        (select max(load_id) from {{ ref('store_day') }}),
        {{ recorded_load_id('exception_list') }}
    ) as source_load_id

),

sections as (

    select * from window_section
    union all
    select * from period_section
    union all
    select * from day_section
    union all
    select * from store_section
    union all
    select * from trade_area_section

)

select
    cast(section as text) as section,
    period,
    period_start,
    period_end,
    date,
    store_id,
    store_name,
    trade_area_profile,
    sort_order,
    store_count,
    total_sales,
    cast(total_transactions as bigint) as total_transactions,
    avg_labor_cost_pct,
    avg_sales_per_store,
    cast(exception_count as integer) as exception_count,
    cast(info_count as integer) as info_count,
    cast(warning_count as integer) as warning_count,
    cast(critical_count as integer) as critical_count,
    cast(store_days as bigint) as store_days,
    build_source.source_load_id
from sections
cross join build_source
