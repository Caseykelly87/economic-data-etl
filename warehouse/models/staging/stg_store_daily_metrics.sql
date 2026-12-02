-- One row per store-day. Renames and types only; load bookkeeping is dropped.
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
        labor_cost_pct
    from source

)

select * from renamed
