-- Staging types money as numeric(14, 2) and rates as numeric(9, 4) so the
-- marts can add them up exactly. That is only safe while every landed
-- value has at most that many decimals. This joins every landed row to
-- its staged row and returns each one whose staged value, cast back to
-- double precision, is not the landed value (or that has no staged row).
-- If the sim ever emits more decimals, this fails instead of the marts
-- rounding silently.
with store_changes as (

    select
        'store_daily_metrics' as landing_table,
        landed.date,
        landed.store_id,
        cast(null as integer) as department_id
    from {{ source('grocery', 'store_daily_metrics') }} as landed
    left join {{ ref('stg_store_daily_metrics') }} as staged
        on landed.date = staged.sales_date
        and landed.store_id = staged.store_id
    where staged.store_id is null
        or cast(staged.net_sales as double precision) <> landed.total_sales
        or cast(staged.labor_cost_pct as double precision)
            is distinct from landed.labor_cost_pct

),

department_changes as (

    select
        'department_daily_metrics' as landing_table,
        landed.date,
        landed.store_id,
        landed.department_id
    from {{ source('grocery', 'department_daily_metrics') }} as landed
    left join {{ ref('stg_department_daily_metrics') }} as staged
        on landed.date = staged.sales_date
        and landed.store_id = staged.store_id
        and landed.department_id = staged.department_id
    where staged.store_id is null
        or cast(staged.net_sales as double precision) <> landed.net_sales
        or cast(staged.gross_margin_pct as double precision) <> landed.gross_margin_pct

)

select * from store_changes
union all
select * from department_changes
