-- The serving marts' sums equal the same sums taken straight from the
-- landing tables, to the cent: chain sales and transactions per date and
-- over the window, sales and transactions per store, and per department
-- the sales, transactions and units after a SELECT DISTINCT over the
-- landing rows (the API's de-duplication) with the duplicates it drops.
-- Landing money is a float sum rounded to cents; the marts hold the
-- exact decimal sum as double precision, so the two compare equal.
-- Returns each check that differs.
{%- set cents = "cast(round(cast(sum({}) as numeric), 2) as double precision)" %}
with landed_days as (

    select
        date,
        {{ cents.format('total_sales') }} as total_sales,
        sum(transaction_count) as transactions
    from {{ source('grocery', 'store_daily_metrics') }}
    group by date

),

day_mismatches as (

    select 'dashboard day ' || coalesce(landed.date, mart.date) as check_name
    from landed_days as landed
    full outer join (
        select date, total_sales, total_transactions
        from {{ ref('dashboard_summary') }}
        where section = 'day'
    ) as mart on landed.date = mart.date
    where landed.date is null or mart.date is null
        or landed.total_sales <> mart.total_sales
        or landed.transactions <> mart.total_transactions

),

window_mismatch as (

    select 'dashboard window' as check_name
    from (
        select
            {{ cents.format('total_sales') }} as total_sales,
            sum(transaction_count) as transactions,
            min(date) as first_date,
            max(date) as last_date
        from {{ source('grocery', 'store_daily_metrics') }}
    ) as landed
    full outer join (
        select total_sales, total_transactions, period_start, period_end
        from {{ ref('dashboard_summary') }}
        where section = 'window'
    ) as mart on true
    where landed.total_sales is distinct from mart.total_sales
        or landed.transactions is distinct from mart.total_transactions
        or landed.first_date is distinct from mart.period_start
        or landed.last_date is distinct from mart.period_end

),

store_mismatches as (

    select 'store ' || coalesce(landed.store_id, mart.store_id) as check_name
    from (
        select
            store_id,
            {{ cents.format('total_sales') }} as total_sales,
            sum(transaction_count) as transactions
        from {{ source('grocery', 'store_daily_metrics') }}
        group by store_id
    ) as landed
    full outer join (
        select store_id, total_sales, total_transactions
        from {{ ref('store_summary') }}
        where section = 'store' and total_transactions > 0
    ) as mart on landed.store_id = mart.store_id
    where landed.store_id is null or mart.store_id is null
        or landed.total_sales <> mart.total_sales
        or landed.transactions <> mart.total_transactions

),

landed_departments as (

    select
        department_id,
        {{ cents.format('net_sales') }} as net_sales,
        sum(transactions) as transactions,
        sum(units_sold) as units_sold
    from (
        select distinct
            date, store_id, department_id, net_sales,
            transactions, units_sold, gross_margin_pct
        from {{ source('grocery', 'department_daily_metrics') }}
    ) as deduplicated
    group by department_id

),

landed_duplicates as (

    select
        department_id,
        count(*) - count(distinct (
            date, store_id, department_id, net_sales,
            transactions, units_sold, gross_margin_pct
        )) as duplicates
    from {{ source('grocery', 'department_daily_metrics') }}
    group by department_id

),

department_mismatches as (

    select 'department ' || coalesce(landed.department_id, mart.department_id) as check_name
    from landed_departments as landed
    inner join landed_duplicates
        on landed.department_id = landed_duplicates.department_id
    full outer join (
        select department_id, net_sales, transactions, units_sold, exact_duplicate_rows_dropped
        from {{ ref('department_summary') }}
        where period_grain = 'window'
    ) as mart on landed.department_id = mart.department_id
    where landed.department_id is null or mart.department_id is null
        or landed.net_sales <> mart.net_sales
        or landed.transactions <> mart.transactions
        or landed.units_sold <> mart.units_sold
        or landed_duplicates.duplicates <> mart.exact_duplicate_rows_dropped

)

select * from day_mismatches
union all
select * from window_mismatch
union all
select * from store_mismatches
union all
select * from department_mismatches
