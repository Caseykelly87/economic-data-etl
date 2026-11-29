-- Every store in the store dimension has a sales row on every day of the
-- data window. Returns each missing store-day.
with expected_store_days as (

    select
        dates.calendar_date,
        stores.store_id
    from {{ ref('dim_fiscal_date') }} as dates
    cross join {{ ref('dim_store') }} as stores

),

actual_store_days as (

    select
        sales_date,
        store_id
    from {{ ref('fct_store_daily_sales') }}

)

select
    expected_store_days.calendar_date,
    expected_store_days.store_id
from expected_store_days
left join actual_store_days
    on expected_store_days.calendar_date = actual_store_days.sales_date
    and expected_store_days.store_id = actual_store_days.store_id
where actual_store_days.store_id is null
