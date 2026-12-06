-- One row per store: the store dimension the facts join to.
select
    store_id,
    store_name,
    street,
    subdivision,
    city,
    zip_code,
    county_fips,
    region,
    trade_area_profile,
    square_feet,
    open_date,
    close_date,
    base_daily_revenue
from {{ ref('stg_dim_stores') }}
