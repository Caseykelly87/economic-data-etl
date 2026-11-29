-- The margin mart's net sales fall short of the store sales mart by exactly
-- the department-versus-store differences on the store-days the detection
-- layer flags as reconciliation breaks, and by nothing anywhere else. The
-- sim's integrity breaches leave a department's rows off the store row on
-- purpose, so the two marts do not tie on those days. Returns one row when
-- the gap between the marts differs from the sum over flagged store-days.
with store_total as (

    select sum(net_sales) as net_sales
    from {{ ref('fct_store_daily_sales') }}

),

department_total as (

    select sum(net_sales) as net_sales
    from {{ ref('fct_department_margin_by_fiscal_period') }}

),

reconciliation_breaks as (

    select distinct
        flag_date,
        store_id
    from {{ ref('stg_anomaly_flags') }}
    where rule_id = 'department_reconciliation'

),

department_by_store_day as (

    select
        sales_date,
        store_id,
        sum(net_sales) as department_net_sales
    from {{ ref('stg_department_daily_metrics') }}
    group by sales_date, store_id

),

flagged_difference as (

    select
        sum(store.net_sales - coalesce(department.department_net_sales, 0)) as net_sales
    from {{ ref('fct_store_daily_sales') }} as store
    inner join reconciliation_breaks
        on store.sales_date = reconciliation_breaks.flag_date
        and store.store_id = reconciliation_breaks.store_id
    left join department_by_store_day as department
        on store.sales_date = department.sales_date
        and store.store_id = department.store_id

)

select
    store_total.net_sales - department_total.net_sales as mart_gap,
    flagged_difference.net_sales as flagged_store_day_difference
from store_total
cross join department_total
cross join flagged_difference
where store_total.net_sales - department_total.net_sales
    is distinct from flagged_difference.net_sales
