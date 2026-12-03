-- One row per store-day: the store's figures as landed, its name and
-- trade area, and how many flags it had that day by severity (0 when
-- none). Values are unrounded. It reads the landing table directly
-- because stg_store_daily_metrics renames the columns and rounds net
-- sales to cents, which would change the values this model keeps.
with store_days as (

    select
        date,
        store_id,
        total_sales,
        transaction_count,
        avg_basket_size,
        labor_cost_pct
    from {{ source('grocery', 'store_daily_metrics') }}

),

stores as (

    select
        store_id,
        store_name,
        trade_area_profile
    from {{ ref('stg_dim_stores') }}

),

flag_counts as (

    select
        flag_date,
        store_id,
        count(*) as flag_count,
        count(*) filter (where severity_level = 'info') as info_count,
        count(*) filter (where severity_level = 'warning') as warning_count,
        count(*) filter (where severity_level = 'critical') as critical_count
    from {{ ref('stg_anomaly_flags') }}
    group by flag_date, store_id

)

select
    store_days.date,
    store_days.store_id,
    stores.store_name,
    stores.trade_area_profile,
    store_days.total_sales,
    store_days.transaction_count,
    store_days.avg_basket_size,
    store_days.labor_cost_pct,
    cast(coalesce(flag_counts.flag_count, 0) as integer) as flag_count,
    cast(coalesce(flag_counts.info_count, 0) as integer) as info_count,
    cast(coalesce(flag_counts.warning_count, 0) as integer) as warning_count,
    cast(coalesce(flag_counts.critical_count, 0) as integer) as critical_count
from store_days
left join stores
    on store_days.store_id = stores.store_id
left join flag_counts
    on store_days.date = flag_counts.flag_date
    and store_days.store_id = flag_counts.store_id
