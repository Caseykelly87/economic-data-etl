-- Department net sales add up to the store's net sales on every store-day,
-- within the reconciliation tolerance, except store-days the detection
-- layer flags as reconciliation breaks. Duplicate department rows are
-- already removed in staging, so a flagged duplicate day reconciles too;
-- the exception covers the injected integrity breaches.
with department_totals as (

    select
        sales_date,
        store_id,
        sum(net_sales) as department_net_sales
    from {{ ref('stg_department_daily_metrics') }}
    group by sales_date, store_id

),

store_totals as (

    select
        sales_date,
        store_id,
        net_sales as store_net_sales
    from {{ ref('fct_store_daily_sales') }}

),

reconciliation_breaks as (

    select distinct
        flag_date,
        store_id
    from {{ ref('stg_anomaly_flags') }}
    where rule_id = 'department_reconciliation'

)

select
    store_totals.sales_date,
    store_totals.store_id,
    store_totals.store_net_sales,
    department_totals.department_net_sales
from store_totals
left join department_totals
    on store_totals.sales_date = department_totals.sales_date
    and store_totals.store_id = department_totals.store_id
left join reconciliation_breaks
    on store_totals.sales_date = reconciliation_breaks.flag_date
    and store_totals.store_id = reconciliation_breaks.store_id
where reconciliation_breaks.flag_date is null
    and (
        department_totals.department_net_sales is null
        or abs(store_totals.store_net_sales - department_totals.department_net_sales)
            > {{ var('reconciliation_tolerance') }}
    )
