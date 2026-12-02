-- Department aggregates the API serves: one row per department over the
-- whole loaded window (period_grain 'window', period_month null) and one
-- per department and calendar month (period_grain 'month'). Built on the
-- staged rows, so exact duplicate rows are counted once; the number
-- dropped is reported per row. Margin is weighted by sales:
-- sum(net_sales * gross_margin_pct) / sum(net_sales). Values are
-- unrounded double precision; the API rounds them.
with department_days as (

    select
        sales_date,
        store_id,
        department_id,
        cast(net_sales as double precision) as net_sales,
        transactions,
        units_sold,
        gross_margin_pct,
        source_row_count
    from {{ ref('stg_department_daily_metrics') }}

),

tagged as (

    select
        'window' as period_grain,
        cast(null as date) as period_month,
        department_days.*
    from department_days

    union all

    select
        'month' as period_grain,
        cast(date_trunc('month', sales_date) as date) as period_month,
        department_days.*
    from department_days

),

by_department as (

    select
        period_grain,
        period_month,
        department_id,
        min(sales_date) as period_start,
        max(sales_date) as period_end,
        sum(net_sales) as net_sales,
        sum(transactions) as transactions,
        sum(units_sold) as units_sold,
        count(distinct store_id) as store_count,
        count(distinct sales_date) as days_with_sales,
        sum(net_sales * gross_margin_pct) as gross_margin_dollars,
        sum(source_row_count - 1) as exact_duplicate_rows_dropped
    from tagged
    group by period_grain, period_month, department_id

),

period_totals as (

    select
        period_grain,
        period_month,
        sum(net_sales) as period_net_sales
    from by_department
    group by period_grain, period_month

)

select
    cast(by_department.period_grain as text) as period_grain,
    by_department.period_month,
    by_department.period_start,
    by_department.period_end,
    by_department.department_id,
    by_department.net_sales,
    cast(by_department.transactions as bigint) as transactions,
    cast(by_department.units_sold as bigint) as units_sold,
    cast(by_department.store_count as integer) as store_count,
    cast(by_department.days_with_sales as integer) as days_with_sales,
    by_department.gross_margin_dollars,
    by_department.gross_margin_dollars / nullif(by_department.net_sales, 0)
        as gross_margin_pct,
    by_department.net_sales / nullif(period_totals.period_net_sales, 0) as revenue_share,
    cast(by_department.exact_duplicate_rows_dropped as integer)
        as exact_duplicate_rows_dropped
from by_department
inner join period_totals
    on by_department.period_grain = period_totals.period_grain
    and by_department.period_month is not distinct from period_totals.period_month
