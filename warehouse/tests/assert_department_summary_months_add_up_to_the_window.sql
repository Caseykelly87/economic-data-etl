-- For every department, the month rows of department_summary add up to its
-- window row (net sales within a cent, units, transactions and dropped
-- duplicates exactly), and window revenue shares add up to 1. Returns each
-- department or check that does not hold.
with window_rows as (

    select
        department_id,
        net_sales,
        units_sold,
        transactions,
        exact_duplicate_rows_dropped
    from {{ ref('department_summary') }}
    where period_grain = 'window'

),

month_sums as (

    select
        department_id,
        sum(net_sales) as net_sales,
        sum(units_sold) as units_sold,
        sum(transactions) as transactions,
        sum(exact_duplicate_rows_dropped) as exact_duplicate_rows_dropped
    from {{ ref('department_summary') }}
    where period_grain = 'month'
    group by department_id

),

department_mismatches as (

    select
        cast(window_rows.department_id as text) as subject,
        window_rows.net_sales as window_net_sales,
        month_sums.net_sales as month_net_sales
    from window_rows
    full outer join month_sums
        on window_rows.department_id = month_sums.department_id
    where month_sums.department_id is null
        or window_rows.department_id is null
        or abs(window_rows.net_sales - month_sums.net_sales) > 0.01
        or window_rows.units_sold <> month_sums.units_sold
        or window_rows.transactions <> month_sums.transactions
        or window_rows.exact_duplicate_rows_dropped <> month_sums.exact_duplicate_rows_dropped

),

share_mismatch as (

    select
        'window revenue_share' as subject,
        sum(revenue_share) as window_net_sales,
        cast(null as double precision) as month_net_sales
    from {{ ref('department_summary') }}
    where period_grain = 'window'
    having abs(sum(revenue_share) - 1) > 1e-9

)

select * from department_mismatches
union all
select * from share_mismatch
