-- One row per detection rule, store and calendar month that had at least
-- one flag: how many store-days fired and how they split by severity.
-- rule_group says whether the rule is scored against injected anomalies
-- or only counts unlabelled outliers (seed detection_rule_groups, the same
-- split as scripts/evaluate_detection.py).
with flags as (

    select
        flag_date,
        store_id,
        rule_id,
        severity_level,
        severity_score
    from {{ ref('stg_anomaly_flags') }}

),

rule_groups as (

    select
        rule_id,
        rule_group
    from {{ ref('detection_rule_groups') }}

),

monthly as (

    select
        rule_id,
        store_id,
        cast(date_trunc('month', flag_date) as date) as flag_month,
        count(*) as flag_count,
        count(*) filter (where severity_level = 'info') as info_count,
        count(*) filter (where severity_level = 'warning') as warning_count,
        count(*) filter (where severity_level = 'critical') as critical_count,
        max(severity_score) as max_severity_score
    from flags
    group by rule_id, store_id, flag_month

)

select
    monthly.rule_id,
    cast(rule_groups.rule_group as text) as rule_group,
    monthly.store_id,
    monthly.flag_month,
    monthly.flag_count,
    monthly.info_count,
    monthly.warning_count,
    monthly.critical_count,
    monthly.max_severity_score
from monthly
left join rule_groups
    on monthly.rule_id = rule_groups.rule_id
