-- One row per detection rule, store and calendar month that had at least
-- one flag: how many store-days fired and how they split by severity.
-- rule_group says whether the rule is scored against injected anomalies
-- or only counts unlabelled outliers (from detection_quality.json).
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

    select distinct
        rule_id,
        rule_group
    from {{ ref('stg_detection_quality') }}
    where evaluation_set = 'training'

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
    cast(monthly.rule_id as varchar) as rule_id,
    cast(rule_groups.rule_group as varchar) as rule_group,
    cast(monthly.store_id as integer) as store_id,
    cast(monthly.flag_month as date) as flag_month,
    cast(monthly.flag_count as bigint) as flag_count,
    cast(monthly.info_count as bigint) as info_count,
    cast(monthly.warning_count as bigint) as warning_count,
    cast(monthly.critical_count as bigint) as critical_count,
    cast(monthly.max_severity_score as double) as max_severity_score
from monthly
left join rule_groups
    on monthly.rule_id = rule_groups.rule_id
