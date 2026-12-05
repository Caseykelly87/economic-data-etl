-- Each incremental mart, as left by however many incremental builds have
-- run, holds exactly the rows a full rebuild from today's staging would
-- produce. The full rebuild is the model's own row macro with no date
-- filter (macros/fact_rows.sql), so this checks the incremental path:
-- the choice of dates to rebuild, the delete, and the trailing window's
-- spill into later dates. Rows are compared as multisets (EXCEPT ALL);
-- returns each row found on only one side, with the side and the mart.
with store_day_full as (
    {{ store_day_rows() }}
),

department_day_full as (
    {{ department_day_rows() }}
),

exception_list_full as (
    {{ exception_list_rows() }}
),

store_day_diff as (

    (select 'only in mart' as side, * from {{ ref('store_day') }}
     except all
     select 'only in mart', * from store_day_full)
    union all
    (select 'only in full rebuild', * from store_day_full
     except all
     select 'only in full rebuild', * from {{ ref('store_day') }})

),

department_day_diff as (

    (select 'only in mart' as side, * from {{ ref('department_day') }}
     except all
     select 'only in mart', * from department_day_full)
    union all
    (select 'only in full rebuild', * from department_day_full
     except all
     select 'only in full rebuild', * from {{ ref('department_day') }})

),

exception_list_diff as (

    (select 'only in mart' as side, * from {{ ref('exception_list') }}
     except all
     select 'only in mart', * from exception_list_full)
    union all
    (select 'only in full rebuild', * from exception_list_full
     except all
     select 'only in full rebuild', * from {{ ref('exception_list') }})

)

select 'store_day' as mart, side, date, store_id from store_day_diff
union all
select 'department_day', side, date, store_id from department_day_diff
union all
select 'exception_list', side, date, store_id from exception_list_diff
