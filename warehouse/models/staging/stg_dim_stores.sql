-- One row per store. Renames and types only; ZIP and county FIPS are
-- already zero-padded text in the landing table.
with source as (

    select * from {{ source('grocery', 'dim_stores') }}

),

renamed as (

    select
        store_id,
        store_name,
        address,
        city,
        zip                                         as zip_code,
        county_fips,
        trade_area_profile,
        sqft                                        as square_feet,
        open_date,
        cast(base_daily_revenue as numeric(14, 2))  as base_daily_revenue
    from source

)

select * from renamed
