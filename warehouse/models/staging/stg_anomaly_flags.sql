-- One row per rule firing on a store-day. Renames only. load_id is kept
-- for the incremental marts.
with source as (

    select * from {{ source('grocery', 'anomaly_flags') }}

),

renamed as (

    select
        date                as flag_date,
        store_id,
        rule_id,
        actual_value,
        expected_low,
        expected_high,
        distance_from_band,
        severity_score,
        severity_level,
        load_id
    from source

)

select * from renamed
