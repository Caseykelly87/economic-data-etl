-- One row per store-day-department. Keeps one copy of each exact
-- duplicate row (identical in all seven values as landed): the sim
-- injects whole-row duplicates on purpose and the detection layer flags
-- them. source_row_count says how many identical landing rows the staged
-- row stands for. Then renames and types: money numeric(14, 2), the
-- margin rate numeric(9, 4), both lossless (assert_staging_casts_are_lossless).
-- load_id is kept for the incremental marts; every row of a date comes
-- from the same run, so it does not split a duplicate pair.
with source as (

    select * from {{ source('grocery', 'department_daily_metrics') }}

),

deduplicated as (

    select
        date,
        store_id,
        department_id,
        net_sales,
        transactions,
        units_sold,
        gross_margin_pct,
        load_id,
        count(*) as source_row_count
    from source
    group by
        date, store_id, department_id, net_sales,
        transactions, units_sold, gross_margin_pct, load_id

),

renamed as (

    select
        date                                    as sales_date,
        store_id,
        department_id,
        cast(net_sales as numeric(14, 2))       as net_sales,
        transactions,
        units_sold,
        cast(gross_margin_pct as numeric(9, 4)) as gross_margin_pct,
        cast(source_row_count as integer)       as source_row_count,
        load_id
    from deduplicated

)

select * from renamed
