-- One row per store-day-department. Renames and types, and drops exact
-- duplicate rows: the sim injects whole-row duplicates on purpose, and
-- the detection layer flags them, so the warehouse keeps one copy.
with source as (

    select * from {{ source('canonical', 'department_daily_metrics') }}

),

renamed as (

    select
        cast(date as date)                  as sales_date,
        cast(store_id as integer)           as store_id,
        cast(department_id as integer)      as department_id,
        cast(net_sales as decimal(14, 2))   as net_sales,
        cast(transactions as integer)       as transactions,
        cast(units_sold as integer)         as units_sold,
        cast(gross_margin_pct as double)    as gross_margin_pct
    from source

),

deduplicated as (

    select distinct * from renamed

)

select * from deduplicated
