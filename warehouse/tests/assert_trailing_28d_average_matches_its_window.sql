-- The trailing 28-day average is the mean net sales of the store's rows
-- from the day itself back through the 27 calendar days before it. This
-- recomputes it directly from staging for one store on a day with a short
-- window and on days with a full one, and returns each probe day where the
-- mart's average or day count differs. The detection rule's baseline is a
-- different window: it uses the 28 rows before the day and leaves the day
-- out, so the two figures are not interchangeable.
with probes as (

    select
        1 as store_id,
        cast(probe_date as date) as sales_date
    from (values ('2024-01-10'), ('2024-02-01'), ('2024-03-15'), ('2025-06-30'))
        as probe_days(probe_date)

),

direct as (

    select
        probes.store_id,
        probes.sales_date,
        cast(round(avg(staged.net_sales), 2) as decimal(18, 2)) as direct_avg_net_sales,
        count(*) as direct_days
    from probes
    inner join {{ ref('stg_store_daily_metrics') }} as staged
        on probes.store_id = staged.store_id
        and staged.sales_date between probes.sales_date - 27 and probes.sales_date
    group by probes.store_id, probes.sales_date

)

select
    direct.sales_date,
    direct.store_id,
    direct.direct_avg_net_sales,
    mart.trailing_28d_avg_net_sales as mart_avg_net_sales,
    direct.direct_days,
    mart.trailing_28d_days as mart_days
from direct
left join {{ ref('fct_store_daily_sales') }} as mart
    on direct.store_id = mart.store_id
    and direct.sales_date = mart.sales_date
where mart.sales_date is null
    or direct.direct_avg_net_sales is distinct from mart.trailing_28d_avg_net_sales
    or direct.direct_days is distinct from mart.trailing_28d_days
