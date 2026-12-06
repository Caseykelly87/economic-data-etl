-- Everything /summary/stores and /summary/stores/{store_id} show, for
-- every store of the store dimension that has opened by the last date of
-- the store data, in rows told apart by section:
--
--   store       one row per store: the dimension, whether it is open on
--               the last date, whole-window totals and flag counts (all
--               dates), and the current-year figures
--   day         one row per date of the store's current year, with the
--               same day a year earlier (none for 29 February)
--   department  the current year's department mix, after de-duplication
--   flag        every flag of the store, all dates, values as landed
--
-- The current year is the calendar year of the store's last date. Sums
-- are exact; averages and ratios are rounded once (macros/rounding.sql).
-- Rebuilt in full on every run from the daily marts.
-- Each build records the landing load it reflects in marts.mart_builds.
{{ config(post_hook="{{ record_mart_build_from_rows() }}") }}
{#- Null placeholders for the columns a section does not use. -#}
{%- set no_store_columns -%}
        cast(null as text) as store_name,
        cast(null as text) as street,
        cast(null as text) as subdivision,
        cast(null as text) as city,
        cast(null as text) as zip,
        cast(null as text) as county_fips,
        cast(null as text) as region,
        cast(null as text) as trade_area_profile,
        cast(null as integer) as sqft,
        cast(null as date) as open_date,
        cast(null as date) as close_date,
        cast(null as boolean) as is_open,
        cast(null as double precision) as base_daily_revenue,
        cast(null as date) as window_start,
        cast(null as date) as window_end,
{%- endset -%}
{%- set no_store_totals -%}
        cast(null as bigint) as total_transactions,
        cast(null as bigint) as exception_count,
        cast(null as bigint) as info_count,
        cast(null as bigint) as warning_count,
        cast(null as bigint) as critical_count,
        cast(null as integer) as current_year,
        cast(null as integer) as prior_year,
        cast(null as date) as year_start,
        cast(null as date) as year_end,
        cast(null as double precision) as year_total_sales,
        cast(null as bigint) as year_total_transactions,
        cast(null as double precision) as year_avg_labor_cost_pct,
        cast(null as bigint) as year_duplicate_rows_dropped,
{%- endset -%}
{%- set no_flag_columns -%}
        cast(null as text) as rule_id,
        cast(null as double precision) as actual_value,
        cast(null as double precision) as expected_low,
        cast(null as double precision) as expected_high,
        cast(null as double precision) as distance_from_band,
        cast(null as double precision) as severity_score,
        cast(null as text) as severity_level
{%- endset %}

with stores as (

    select
        store_id,
        store_name,
        street,
        subdivision,
        city,
        zip_code,
        county_fips,
        region,
        trade_area_profile,
        square_feet,
        open_date,
        close_date,
        base_daily_revenue
    from {{ ref('dim_store') }}

),

store_days as (

    select
        date,
        store_id,
        total_sales,
        transaction_count,
        labor_cost_pct
    from {{ ref('store_day') }}

),

flags as (

    select
        date,
        store_id,
        rule_id,
        actual_value,
        expected_low,
        expected_high,
        distance_from_band,
        severity_score,
        severity_level
    from {{ ref('exception_list') }}

),

data_window as (

    select
        min(date) as window_start,
        max(date) as window_end
    from store_days

),

window_totals as (

    select
        store_id,
        sum(total_sales) as total_sales,
        sum(transaction_count) as total_transactions
    from store_days
    group by store_id

),

flag_totals as (

    select
        store_id,
        count(*) filter (where severity_level = 'info') as info_count,
        count(*) filter (where severity_level = 'warning') as warning_count,
        count(*) filter (where severity_level = 'critical') as critical_count
    from flags
    group by store_id

),

current_years as (

    select
        store_id,
        cast(extract(year from max(date)) as integer) as current_year
    from store_days
    group by store_id

),

year_days as (

    select
        store_days.*,
        current_years.current_year
    from store_days
    inner join current_years
        on store_days.store_id = current_years.store_id
        and extract(year from store_days.date) = current_years.current_year

),

year_totals as (

    select
        store_id,
        min(date) as year_start,
        max(date) as year_end,
        sum(total_sales) as total_sales,
        sum(transaction_count) as total_transactions,
        avg(labor_cost_pct) as avg_labor_cost_pct
    from year_days
    group by store_id

),

year_departments as (

    select
        department_day.store_id,
        department_day.department_id,
        sum(department_day.net_sales) as net_sales,
        sum(department_day.source_row_count - 1) as duplicate_rows
    from {{ ref('department_day') }} as department_day
    inner join current_years
        on department_day.store_id = current_years.store_id
        and extract(year from department_day.date) = current_years.current_year
    group by department_day.store_id, department_day.department_id

),

year_department_totals as (

    select
        store_id,
        sum(net_sales) as net_sales,
        sum(duplicate_rows) as duplicate_rows
    from year_departments
    group by store_id

),

store_section as (

    select
        'store' as section,
        stores.store_id,
        stores.store_name,
        stores.street,
        stores.subdivision,
        stores.city,
        stores.zip_code as zip,
        stores.county_fips,
        stores.region,
        stores.trade_area_profile,
        stores.square_feet as sqft,
        stores.open_date,
        stores.close_date,
        stores.close_date is null or stores.close_date > data_window.window_end as is_open,
        cast(stores.base_daily_revenue as double precision) as base_daily_revenue,
        data_window.window_start,
        data_window.window_end,
        {{ money('coalesce(window_totals.total_sales, 0)') }} as total_sales,
        coalesce(window_totals.total_transactions, 0) as total_transactions,
        coalesce(flag_totals.info_count + flag_totals.warning_count
            + flag_totals.critical_count, 0) as exception_count,
        coalesce(flag_totals.info_count, 0) as info_count,
        coalesce(flag_totals.warning_count, 0) as warning_count,
        coalesce(flag_totals.critical_count, 0) as critical_count,
        current_years.current_year,
        current_years.current_year - 1 as prior_year,
        year_totals.year_start,
        year_totals.year_end,
        {{ money('coalesce(year_totals.total_sales, 0)') }} as year_total_sales,
        coalesce(year_totals.total_transactions, 0) as year_total_transactions,
        {{ ratio('year_totals.avg_labor_cost_pct') }} as year_avg_labor_cost_pct,
        coalesce(year_department_totals.duplicate_rows, 0) as year_duplicate_rows_dropped,
        cast(null as date) as date,
        cast(null as double precision) as prior_year_total_sales,
        cast(null as integer) as department_id,
        cast(null as double precision) as net_sales,
        cast(null as double precision) as revenue_share,
        cast(null as text) as rule_id,
        cast(null as double precision) as actual_value,
        cast(null as double precision) as expected_low,
        cast(null as double precision) as expected_high,
        cast(null as double precision) as distance_from_band,
        cast(null as double precision) as severity_score,
        cast(null as text) as severity_level
    from stores
    -- a store not open yet on the last date has no figures to show
    inner join data_window on stores.open_date <= data_window.window_end
    left join window_totals on stores.store_id = window_totals.store_id
    left join flag_totals on stores.store_id = flag_totals.store_id
    left join current_years on stores.store_id = current_years.store_id
    left join year_totals on stores.store_id = year_totals.store_id
    left join year_department_totals on stores.store_id = year_department_totals.store_id

),

day_section as (

    select
        'day' as section,
        year_days.store_id,
        {{ no_store_columns }}
        {{ money('year_days.total_sales') }} as total_sales,
        {{ no_store_totals }}
        year_days.date,
        {{ money('prior.total_sales') }} as prior_year_total_sales,
        cast(null as integer) as department_id,
        cast(null as double precision) as net_sales,
        cast(null as double precision) as revenue_share,
        {{ no_flag_columns }}
    from year_days
    inner join stores on year_days.store_id = stores.store_id
    left join store_days as prior
        on prior.store_id = year_days.store_id
        -- the same calendar day a year earlier; 29 February has none
        and not (extract(month from year_days.date) = 2 and extract(day from year_days.date) = 29)
        and prior.date = cast(year_days.date - interval '1 year' as date)

),

department_section as (

    select
        'department' as section,
        year_departments.store_id,
        {{ no_store_columns }}
        cast(null as double precision) as total_sales,
        {{ no_store_totals }}
        cast(null as date) as date,
        cast(null as double precision) as prior_year_total_sales,
        year_departments.department_id,
        {{ money('year_departments.net_sales') }} as net_sales,
        {{ share('year_departments.net_sales', 'year_department_totals.net_sales') }}
            as revenue_share,
        {{ no_flag_columns }}
    from year_departments
    inner join stores on year_departments.store_id = stores.store_id
    inner join year_department_totals
        on year_departments.store_id = year_department_totals.store_id

),

flag_section as (

    select
        'flag' as section,
        flags.store_id,
        {{ no_store_columns }}
        cast(null as double precision) as total_sales,
        {{ no_store_totals }}
        flags.date,
        cast(null as double precision) as prior_year_total_sales,
        cast(null as integer) as department_id,
        cast(null as double precision) as net_sales,
        cast(null as double precision) as revenue_share,
        flags.rule_id,
        flags.actual_value,
        flags.expected_low,
        flags.expected_high,
        flags.distance_from_band,
        flags.severity_score,
        flags.severity_level
    from flags
    inner join stores on flags.store_id = stores.store_id

),

-- The landing load this mart reflects: the oldest of what its inputs were
-- built from (least ignores an empty input), so an input that was not
-- rebuilt shows as a lower value. exception_list records its load in
-- marts.mart_builds. See macros/incremental_dates.sql.
build_source as (

    select least(
        (select max(load_id) from {{ ref('store_day') }}),
        (select max(load_id) from {{ ref('department_day') }}),
        {{ recorded_load_id('exception_list') }}
    ) as source_load_id

),

sections as (

    select * from store_section
    union all
    select * from day_section
    union all
    select * from department_section
    union all
    select * from flag_section

)

select
    cast(section as text) as section,
    store_id,
    store_name,
    street,
    subdivision,
    city,
    zip,
    county_fips,
    region,
    trade_area_profile,
    sqft,
    open_date,
    close_date,
    is_open,
    base_daily_revenue,
    window_start,
    window_end,
    total_sales,
    cast(total_transactions as bigint) as total_transactions,
    cast(exception_count as integer) as exception_count,
    cast(info_count as integer) as info_count,
    cast(warning_count as integer) as warning_count,
    cast(critical_count as integer) as critical_count,
    current_year,
    prior_year,
    year_start,
    year_end,
    year_total_sales,
    cast(year_total_transactions as bigint) as year_total_transactions,
    year_avg_labor_cost_pct,
    cast(year_duplicate_rows_dropped as integer) as year_duplicate_rows_dropped,
    date,
    prior_year_total_sales,
    department_id,
    net_sales,
    revenue_share,
    rule_id,
    actual_value,
    expected_low,
    expected_high,
    distance_from_band,
    severity_score,
    severity_level,
    build_source.source_load_id
from sections
cross join build_source
