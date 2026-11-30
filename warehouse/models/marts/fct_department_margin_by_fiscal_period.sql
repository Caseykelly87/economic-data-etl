-- One row per fiscal period and department, chain-wide: net sales, gross
-- margin dollars and the resulting margin rate. Margin dollars are
-- rebuilt from each row's net sales and margin rate, so the period rate
-- is weighted by sales rather than an average of daily rates.
with department_days as (

    select
        sales_date,
        store_id,
        department_id,
        net_sales,
        units_sold,
        gross_margin_pct
    from {{ ref('stg_department_daily_metrics') }}

),

fiscal_dates as (

    select
        calendar_date,
        fiscal_year,
        fiscal_period
    from {{ ref('dim_fiscal_date') }}

),

department_days_with_period as (

    select
        fiscal_dates.fiscal_year,
        fiscal_dates.fiscal_period,
        department_days.sales_date,
        department_days.department_id,
        department_days.net_sales,
        department_days.units_sold,
        department_days.net_sales * department_days.gross_margin_pct as gross_margin
    from department_days
    inner join fiscal_dates
        on department_days.sales_date = fiscal_dates.calendar_date

),

by_period as (

    select
        fiscal_year,
        fiscal_period,
        department_id,
        min(sales_date) as first_sales_date,
        max(sales_date) as last_sales_date,
        count(distinct sales_date) as days_in_data,
        count(*) as store_days,
        sum(net_sales) as net_sales,
        sum(units_sold) as units_sold,
        sum(gross_margin) as gross_margin
    from department_days_with_period
    group by fiscal_year, fiscal_period, department_id

)

select
    cast(fiscal_year as integer) as fiscal_year,
    cast(fiscal_period as integer) as fiscal_period,
    cast(department_id as integer) as department_id,
    cast(first_sales_date as date) as first_sales_date,
    cast(last_sales_date as date) as last_sales_date,
    cast(days_in_data as integer) as days_in_data,
    cast(store_days as integer) as store_days,
    cast(net_sales as decimal(18, 2)) as net_sales,
    cast(units_sold as bigint) as units_sold,
    cast(round(gross_margin, 2) as decimal(18, 2)) as gross_margin,
    cast(round(gross_margin / nullif(cast(net_sales as double), 0), 4) as double) as gross_margin_pct
from by_period
