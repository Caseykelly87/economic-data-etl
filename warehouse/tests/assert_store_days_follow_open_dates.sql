-- A store is open on open_date <= date < close_date (no close date: still
-- open). Over the data window, every store has a sales row on each day it
-- is open and none on a day it is not. Returns each missing store-day and
-- each store-day outside the store's open span.
with stores as (

    select
        store_id,
        open_date,
        close_date
    from {{ ref('dim_store') }}

),

expected_store_days as (

    select
        dates.calendar_date,
        stores.store_id
    from {{ ref('dim_fiscal_date') }} as dates
    inner join stores
        on dates.calendar_date >= stores.open_date
        and (stores.close_date is null or dates.calendar_date < stores.close_date)

),

actual_store_days as (

    select
        date as sales_date,
        store_id
    from {{ ref('store_day') }}

)

select
    'missing' as problem,
    expected_store_days.calendar_date,
    expected_store_days.store_id
from expected_store_days
left join actual_store_days
    on expected_store_days.calendar_date = actual_store_days.sales_date
    and expected_store_days.store_id = actual_store_days.store_id
where actual_store_days.store_id is null

union all

select
    'outside open dates' as problem,
    actual_store_days.sales_date,
    actual_store_days.store_id
from actual_store_days
inner join stores
    on actual_store_days.store_id = stores.store_id
where actual_store_days.sales_date < stores.open_date
    or actual_store_days.sales_date >= stores.close_date
