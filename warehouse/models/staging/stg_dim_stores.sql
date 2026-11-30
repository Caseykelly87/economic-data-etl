-- One row per store. Renames and types only; ZIP and county FIPS become
-- zero-padded text because they are codes, not quantities.
with source as (

    select * from {{ source('canonical', 'dim_stores') }}

),

renamed as (

    select
        cast(store_id as integer)                   as store_id,
        store_name,
        address,
        city,
        lpad(cast(zip as varchar), 5, '0')          as zip_code,
        lpad(cast(county_fips as varchar), 5, '0')  as county_fips,
        trade_area_profile,
        cast(sqft as integer)                       as square_feet,
        cast(open_date as date)                     as open_date,
        cast(base_daily_revenue as decimal(14, 2))  as base_daily_revenue
    from source

)

select * from renamed
