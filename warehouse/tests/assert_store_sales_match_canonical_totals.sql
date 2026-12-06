-- Net sales per calendar year in store_day equal the published totals of
-- the chain the database holds (vars.expected_net_sales_by_chain), for
-- each year listed there; a listed year with no data fails. The chain is
-- the one the latest successful load recorded in ops.pipeline_runs; a
-- chain with no published totals, or a database whose runs name no chain,
-- is not checked, and neither are later years added by the daily loads.
-- Returns each listed year that differs.
--
-- ops.pipeline_runs is named directly, not as a dbt source: a test whose
-- only model parent is store_day stops the serving marts built on
-- store_day when it fails, and a second parent would let them build.
with loaded_chain as (

    select chain_id
    from ops.pipeline_runs
    where status = 'succeeded' and chain_id is not null
    order by run_id desc
    limit 1

),

published as (

    {% for chain_id, years in var('expected_net_sales_by_chain').items() %}
    {% set chain_loop = loop %}
    {% for year, total in years.items() %}
    select
        '{{ chain_id }}' as chain_id,
        {{ year }} as calendar_year,
        cast({{ total }} as numeric(18, 2)) as expected_net_sales
    {% if not (loop.last and chain_loop.last) %}union all{% endif %}
    {% endfor %}
    {% endfor %}

),

expected as (

    select published.calendar_year, published.expected_net_sales
    from published
    inner join loaded_chain on published.chain_id = loaded_chain.chain_id

),

actual as (

    select
        cast(extract(year from date) as integer) as calendar_year,
        sum(total_sales) as actual_net_sales
    from {{ ref('store_day') }}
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
