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
    cast(store_id as integer) as store_id,
    cast(store_name as varchar) as store_name,
    cast(address as varchar) as address,
    cast(city as varchar) as city,
    cast(zip_code as varchar) as zip_code,
    cast(county_fips as varchar) as county_fips,
    cast(trade_area_profile as varchar) as trade_area_profile,
    cast(square_feet as integer) as square_feet,
    cast(open_date as date) as open_date,
    cast(base_daily_revenue as decimal(18, 2)) as base_daily_revenue
from stores
