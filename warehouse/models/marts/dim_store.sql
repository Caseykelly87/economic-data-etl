-- One row per store: the store dimension the facts join to.
with stores as (

    select
        store_id,
        store_name,
        address,
        city,
        zip_code,
        county_fips,
        trade_area_profile,
        square_feet,
        open_date,
        base_daily_revenue
    from {{ ref('stg_dim_stores') }}

)

select
    store_id,
    store_name,
    address,
    city,
    zip_code,
    county_fips,
    trade_area_profile,
    square_feet,
    open_date,
    base_daily_revenue
from stores
