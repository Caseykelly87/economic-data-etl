-- Everything /summary/dashboard shows, one row per figure group, told
-- apart by section:
--
--   window      one row: the store data window, totals, severity counts
--   period      recent, pop and yoy (macros/comparison_periods.sql)
--   day         one row per date: chain sales and transactions
--   store       one row per store with sales, ranked by sales
--   trade_area  one row per trade area profile of the store dimension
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
        trade_area_profile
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
        flag_totals.critical_count
    from data_window
    cross join (
        select
            sum(total_sales) as total_sales,
            sum(transaction_count) as total_transactions,
            avg(labor_cost_pct) as avg_labor_cost_pct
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
        avg(store_days.labor_cost_pct) as avg_labor_cost_pct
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
        cast(null as bigint) as critical_count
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
        cast(null as bigint) as critical_count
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
        cast(null as bigint) as critical_count
    from store_sales
    left join stores
        on store_sales.store_id = stores.store_id

),

trade_area_members as (

    select
        stores.trade_area_profile,
        stores.store_id,
        coalesce(store_sales.total_sales, 0) as total_sales,
        (
            select count(*)
            from window_flags
            where window_flags.store_id = stores.store_id
        ) as exception_count
    from stores
    left join store_sales
        on stores.store_id = store_sales.store_id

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
        members.trade_area_profile,
        -- the profiles file's display order (seed trade_area_profiles),
        -- then any profile it does not list, alphabetically
        cast(row_number() over (
            order by
                min(profiles.display_order) nulls last,
                members.trade_area_profile
        ) as integer) as sort_order,
        cast(count(*) as integer) as store_count,
        {{ money('sum(members.total_sales)') }} as total_sales,
        cast(null as bigint) as total_transactions,
        cast(null as double precision) as avg_labor_cost_pct,
        {{ money('sum(members.total_sales) / count(*)') }} as avg_sales_per_store,
        sum(members.exception_count) as exception_count,
        cast(null as bigint) as info_count,
        cast(null as bigint) as warning_count,
        cast(null as bigint) as critical_count
    from trade_area_members as members
    left join {{ ref('trade_area_profiles') }} as profiles
        on members.trade_area_profile = profiles.trade_area_profile
    -- no trade areas without store data, as on the dashboard
    where exists (select 1 from data_window)
    group by members.trade_area_profile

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
    build_source.source_load_id
from sections
cross join build_source
