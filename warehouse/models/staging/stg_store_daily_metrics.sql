-- One row per store-day. Renames and types only.
with source as (

    select * from {{ source('canonical', 'store_daily_metrics') }}

),

renamed as (

    select
        cast(date as date)                  as sales_date,
        cast(store_id as integer)           as store_id,
        cast(total_sales as decimal(14, 2)) as net_sales,
        cast(transaction_count as integer)  as transactions,
        cast(avg_basket_size as double)     as avg_basket,
        cast(labor_cost_pct as double)      as labor_cost_pct
    from source

)

select * from renamed
