-- Rolling department rows up to fiscal periods neither drops nor
-- duplicates sales: the mart's net sales equal deduplicated staging in
-- total. Returns one row when they differ.
with staged as (

    select sum(net_sales) as net_sales
    from {{ ref('stg_department_daily_metrics') }}

),

rolled_up as (

    select sum(net_sales) as net_sales
    from {{ ref('fct_department_margin_by_fiscal_period') }}

)

select
    staged.net_sales as staged_net_sales,
    rolled_up.net_sales as mart_net_sales
from staged
cross join rolled_up
where staged.net_sales is distinct from rolled_up.net_sales
