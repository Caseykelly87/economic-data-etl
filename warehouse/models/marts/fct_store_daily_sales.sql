-- One row per store-day: net sales with the store's trailing 28-day
-- average (the day itself and the 27 calendar days before it), so a day
-- can be read against its recent level.
with daily as (

    select
        sales_date,
        store_id,
        net_sales,
        transactions,
        avg_basket,
        labor_cost_pct
    from {{ ref('stg_store_daily_metrics') }}

),

with_trailing as (

    select
        sales_date,
        store_id,
        net_sales,
        transactions,
        avg_basket,
        labor_cost_pct,
        avg(net_sales) over trailing_28 as trailing_28d_avg_net_sales,
        count(*) over trailing_28 as trailing_28d_days
    from daily
    window trailing_28 as (
        partition by store_id
        order by sales_date
        range between interval 27 days preceding and current row
    )

)

select
    cast(sales_date as date) as sales_date,
    cast(store_id as integer) as store_id,
    cast(net_sales as decimal(18, 2)) as net_sales,
    cast(transactions as integer) as transactions,
    cast(avg_basket as double) as avg_basket,
    cast(labor_cost_pct as double) as labor_cost_pct,
    cast(round(trailing_28d_avg_net_sales, 2) as decimal(18, 2)) as trailing_28d_avg_net_sales,
    cast(trailing_28d_days as integer) as trailing_28d_days,
    trailing_28d_days = 28 as has_full_trailing_window
from with_trailing
