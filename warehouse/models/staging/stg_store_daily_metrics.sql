-- One row per store-day. Renames and types. Money becomes numeric(14, 2)
-- and the labor rate numeric(9, 4), so sums in the marts are exact
-- decimals; assert_staging_casts_are_lossless proves no landed value
-- changes. load_id (the run that wrote the row) is kept: the incremental
-- marts use it to find the dates a newer run has written.
with source as (

    select * from {{ source('grocery', 'store_daily_metrics') }}

),

renamed as (

    select
        date                                    as sales_date,
        store_id,
        cast(total_sales as numeric(14, 2))     as net_sales,
        transaction_count                       as transactions,
        avg_basket_size                         as avg_basket,
        cast(labor_cost_pct as numeric(9, 4))   as labor_cost_pct,
        load_id
    from source

)

select * from renamed
