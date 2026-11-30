-- Net sales per calendar year in the store sales mart equal the published
-- canonical totals (vars.expected_net_sales_by_year), and no other year
-- appears. Returns each year that differs.
with expected as (

    {% for year, total in var('expected_net_sales_by_year').items() %}
    select
        {{ year }} as calendar_year,
        cast({{ total }} as decimal(18, 2)) as expected_net_sales
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

actual as (

    select
        year(sales_date) as calendar_year,
        sum(net_sales) as actual_net_sales
    from {{ ref('fct_store_daily_sales') }}
    group by year(sales_date)

)

select
    coalesce(expected.calendar_year, actual.calendar_year) as calendar_year,
    expected.expected_net_sales,
    actual.actual_net_sales
from expected
full outer join actual
    on expected.calendar_year = actual.calendar_year
where expected.expected_net_sales is distinct from actual.actual_net_sales
