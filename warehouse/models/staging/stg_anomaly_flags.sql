-- One row per rule firing on a store-day. Renames and types only.
with source as (

    select * from {{ source('canonical', 'anomaly_flags') }}

),

renamed as (

    select
        cast(date as date)                  as flag_date,
        cast(store_id as integer)           as store_id,
        rule_id,
        cast(actual_value as double)        as actual_value,
        cast(expected_low as double)        as expected_low,
        cast(expected_high as double)       as expected_high,
        cast(distance_from_band as double)  as distance_from_band,
        cast(severity_score as double)      as severity_score,
        severity_level
    from source

)

select * from renamed
