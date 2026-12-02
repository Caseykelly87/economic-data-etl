-- One row per calendar day in the data window, with the sim engine's
-- fiscal calendar: the fiscal year is the ISO week-numbering year, weeks
-- run Monday to Sunday, and periods follow a 4-4-5 week pattern, with a
-- 53rd week joining period 12.
with bounds as (

    select
        min(sales_date) as first_date,
        max(sales_date) as last_date
    from {{ ref('stg_store_daily_metrics') }}

),

date_spine as (

    select cast(spine.calendar_date as date) as calendar_date
    from bounds
    cross join lateral generate_series(
        bounds.first_date, bounds.last_date, interval '1 day'
    ) as spine(calendar_date)

),

iso_weeks as (

    select
        calendar_date,
        cast(extract(isoyear from calendar_date) as integer) as fiscal_year,
        cast(extract(week from calendar_date) as integer) as fiscal_week
    from date_spine

),

fiscal_periods as (

    select
        calendar_date,
        fiscal_year,
        fiscal_week,
        case
            when fiscal_week <= 4 then 1
            when fiscal_week <= 8 then 2
            when fiscal_week <= 13 then 3
            when fiscal_week <= 17 then 4
            when fiscal_week <= 21 then 5
            when fiscal_week <= 26 then 6
            when fiscal_week <= 30 then 7
            when fiscal_week <= 34 then 8
            when fiscal_week <= 39 then 9
            when fiscal_week <= 43 then 10
            when fiscal_week <= 47 then 11
            else 12
        end as fiscal_period
    from iso_weeks

)

select
    calendar_date,
    cast(extract(year from calendar_date) as integer) as calendar_year,
    cast(extract(month from calendar_date) as integer) as calendar_month,
    cast(extract(isodow from calendar_date) as integer) as iso_day_of_week,
    fiscal_year,
    fiscal_week,
    fiscal_period,
    (fiscal_period - 1) / 3 + 1 as fiscal_quarter
from fiscal_periods
