-- The trailing 28-day average is the mean net sales of the store's rows
-- from the day itself back through the 27 calendar days before it. This
-- recomputes it directly from staging for every store on four probe days
-- taken from the data itself: the store's 10th day (short window), its
-- 32nd day (full window), the middle of its data and its last day. It
-- returns each probe where the mart's average or day count differs, and a
-- row when the probes do not resolve, so the test cannot pass on a window
-- that holds none of them. The detection rule's baseline is a different
-- window: it uses the 28 rows before the day and leaves the day out.
with store_bounds as (

    select
        store_id,
        min(sales_date) as first_date,
        max(sales_date) as last_date
    from {{ ref('stg_store_daily_metrics') }}
    group by store_id

),

probes as (

    select store_id, first_date + 9 as sales_date from store_bounds where first_date + 9 <= last_date
    union
    select store_id, first_date + 31 from store_bounds where first_date + 31 <= last_date
    union
    select store_id, first_date + (last_date - first_date) / 2 from store_bounds
    union
    select store_id, last_date from store_bounds

),

direct as (

    select
        probes.store_id,
        probes.sales_date,
        round(avg(staged.net_sales), 2) as direct_avg_net_sales,
        count(*) as direct_days
    from probes
    inner join {{ ref('stg_store_daily_metrics') }} as staged
        on probes.store_id = staged.store_id
        and staged.sales_date between probes.sales_date - 27 and probes.sales_date
    group by probes.store_id, probes.sales_date

),

mismatches as (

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

),

unresolved as (

    select
        cast(null as date) as sales_date,
        cast(null as integer) as store_id,
        cast(null as numeric) as direct_avg_net_sales,
        cast(null as numeric) as mart_avg_net_sales,
        count(*) as direct_days,
        cast(null as integer) as mart_days
    from direct
    having count(*) < 3 * (select count(*) from store_bounds)
        or (select count(*) from store_bounds) = 0

)

select * from mismatches
union all
select * from unresolved
