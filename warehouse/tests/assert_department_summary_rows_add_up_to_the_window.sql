-- For every department, the day rows and the store rows of
-- department_summary add up to its window row (net sales to the cent,
-- transactions exactly), and the window revenue shares add up to 1
-- within the rounding of ten-odd 6-decimal figures. Returns each
-- department or check that does not hold.
with window_rows as (

    select department_id, net_sales, transactions
    from {{ ref('department_summary') }}
    where period_grain = 'window'

),

day_sums as (

    select department_id, sum(net_sales) as net_sales
    from {{ ref('department_summary') }}
    where period_grain = 'day'
    group by department_id

),

store_sums as (

    select department_id, sum(net_sales) as net_sales, sum(transactions) as transactions
    from {{ ref('department_summary') }}
    where period_grain = 'store'
    group by department_id

),

department_mismatches as (

    select
        cast(window_rows.department_id as text) as subject,
        window_rows.net_sales as window_net_sales,
        day_sums.net_sales as day_net_sales,
        store_sums.net_sales as store_net_sales
    from window_rows
    full outer join day_sums on window_rows.department_id = day_sums.department_id
    full outer join store_sums on window_rows.department_id = store_sums.department_id
    where window_rows.department_id is null
        or day_sums.department_id is null
        or store_sums.department_id is null
        or abs(window_rows.net_sales - day_sums.net_sales) >= 0.005
        or abs(window_rows.net_sales - store_sums.net_sales) >= 0.005
        or window_rows.transactions <> store_sums.transactions

),

share_mismatch as (

    select
        'window revenue_share' as subject,
        sum(revenue_share) as window_net_sales,
        cast(null as double precision) as day_net_sales,
        cast(null as double precision) as store_net_sales
    from {{ ref('department_summary') }}
    where period_grain = 'window'
    having abs(sum(revenue_share) - 1) > 1e-5

)

select * from department_mismatches
union all
select * from share_mismatch
