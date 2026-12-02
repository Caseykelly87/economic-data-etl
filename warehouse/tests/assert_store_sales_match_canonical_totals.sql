-- Net sales per calendar year in the store sales mart equal the published
-- canonical totals (vars.expected_net_sales_by_year) for each year listed
-- there; a listed year with no data fails. Later years, added by the daily
-- loads, are not checked. Returns each listed year that differs.
with expected as (

    {% for year, total in var('expected_net_sales_by_year').items() %}
    select
        {{ year }} as calendar_year,
        cast({{ total }} as numeric(18, 2)) as expected_net_sales
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

actual as (

    select
        cast(extract(year from sales_date) as integer) as calendar_year,
        sum(net_sales) as actual_net_sales
    from {{ ref('fct_store_daily_sales') }}
    group by 1

)

select
    expected.calendar_year,
    expected.expected_net_sales,
    actual.actual_net_sales
from expected
left join actual
    on expected.calendar_year = actual.calendar_year
where expected.expected_net_sales is distinct from actual.actual_net_sales
