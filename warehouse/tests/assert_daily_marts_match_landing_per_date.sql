-- The three daily marts hold, date by date, exactly what was landed:
-- store rows, sales to the cent and transactions; department rows with
-- the dropped duplicates added back (source_row_count), sales to the
-- cent, transactions and units, and the de-duplicated sales against a
-- SELECT DISTINCT over the landing rows (the API's own rule); and flag
-- counts by severity. Landing sums are float sums rounded to cents, a
-- different path from the marts' exact decimals. Returns each date and
-- check that differs, including a date present on one side only.
with landed_store as (

    select
        date,
        count(*) as row_count,
        round(cast(sum(total_sales) as numeric), 2) as total_sales,
        sum(transaction_count) as transactions
    from {{ source('grocery', 'store_daily_metrics') }}
    group by date

),

mart_store as (

    select
        date,
        count(*) as row_count,
        sum(total_sales) as total_sales,
        sum(transaction_count) as transactions
    from {{ ref('store_day') }}
    group by date

),

landed_department as (

    select
        date,
        count(*) as row_count,
        round(cast(sum(net_sales) as numeric), 2) as net_sales,
        sum(transactions) as transactions,
        sum(units_sold) as units_sold
    from {{ source('grocery', 'department_daily_metrics') }}
    group by date

),

landed_distinct as (

    select
        date,
        round(cast(sum(net_sales) as numeric), 2) as net_sales
    from (
        select distinct
            date, store_id, department_id, net_sales,
            transactions, units_sold, gross_margin_pct
        from {{ source('grocery', 'department_daily_metrics') }}
    ) as deduplicated
    group by date

),

mart_department as (

    select
        date,
        sum(source_row_count) as row_count,
        sum(net_sales * source_row_count) as net_sales,
        sum(transactions * source_row_count) as transactions,
        sum(units_sold * source_row_count) as units_sold,
        sum(net_sales) as distinct_net_sales
    from {{ ref('department_day') }}
    group by date

),

landed_flags as (

    select
        date,
        count(*) filter (where severity_level = 'info') as info_count,
        count(*) filter (where severity_level = 'warning') as warning_count,
        count(*) filter (where severity_level = 'critical') as critical_count,
        count(*) as flag_count
    from {{ source('grocery', 'anomaly_flags') }}
    group by date

),

mart_flags as (

    select
        date,
        count(*) filter (where severity_level = 'info') as info_count,
        count(*) filter (where severity_level = 'warning') as warning_count,
        count(*) filter (where severity_level = 'critical') as critical_count,
        count(*) as flag_count
    from {{ ref('exception_list') }}
    group by date

)

select 'store_day' as mart, coalesce(landed.date, mart.date) as date
from landed_store as landed
full outer join mart_store as mart on landed.date = mart.date
where landed.date is null or mart.date is null
    or landed.row_count <> mart.row_count
    or landed.total_sales <> mart.total_sales
    or landed.transactions <> mart.transactions

union all

select 'department_day', coalesce(landed.date, mart.date)
from landed_department as landed
full outer join mart_department as mart on landed.date = mart.date
left join landed_distinct on landed_distinct.date = landed.date
where landed.date is null or mart.date is null
    or landed.row_count <> mart.row_count
    or landed.net_sales <> mart.net_sales
    or landed.transactions <> mart.transactions
    or landed.units_sold <> mart.units_sold
    or landed_distinct.net_sales <> mart.distinct_net_sales

union all

select 'exception_list', coalesce(landed.date, mart.date)
from landed_flags as landed
full outer join mart_flags as mart on landed.date = mart.date
where landed.date is null or mart.date is null
    or landed.flag_count <> mart.flag_count
    or landed.info_count <> mart.info_count
    or landed.warning_count <> mart.warning_count
    or landed.critical_count <> mart.critical_count
