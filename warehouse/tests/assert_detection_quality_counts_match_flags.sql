-- The training figures in detection_quality.json describe the committed
-- flags: for every rule, the flagged store-days it reports equal the
-- distinct store-days that rule fired on in anomaly_flags. Returns each
-- rule where the two disagree.
with reported as (

    select
        rule_id,
        flagged_store_days
    from {{ ref('stg_detection_quality') }}
    where evaluation_set = 'training'

),

observed as (

    select
        rule_id,
        count(distinct (flag_date, store_id)) as flagged_store_days
    from {{ ref('stg_anomaly_flags') }}
    group by rule_id

)

select
    coalesce(reported.rule_id, observed.rule_id) as rule_id,
    reported.flagged_store_days as reported_store_days,
    observed.flagged_store_days as observed_store_days
from reported
full outer join observed
    on reported.rule_id = observed.rule_id
where reported.flagged_store_days is distinct from observed.flagged_store_days
