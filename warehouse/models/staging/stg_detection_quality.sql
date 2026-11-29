-- One row per evaluation set (training, and holdout when present) and
-- rule, flattened from detection_quality.json. Scored rules carry true
-- and false positives; unscored rules carry where their flags landed.
-- Fields that do not apply to a rule's group are null.
with source as (

    select cast(content as json) as doc
    from {{ source('canonical', 'detection_quality') }}

),

evaluation_sets as (

    select 'training' as evaluation_set, doc as figures from source
    union all
    select 'holdout' as evaluation_set, doc -> 'holdout' as figures
    from source
    where json_exists(doc, '$.holdout')

),

scored as (

    select
        evaluation_set,
        rule_id,
        'scored' as rule_group,
        cast(figures -> 'scored_rules' -> rule_id ->> 'flagged_store_days' as integer)
            as flagged_store_days,
        cast(figures -> 'scored_rules' -> rule_id ->> 'target_store_days' as integer)
            as target_store_days,
        cast(figures -> 'scored_rules' -> rule_id ->> 'true_positives' as integer)
            as true_positives,
        cast(figures -> 'scored_rules' -> rule_id ->> 'false_positives' as integer)
            as false_positives,
        cast(figures -> 'scored_rules' -> rule_id ->> 'recall' as double)
            as recall,
        cast(null as integer) as on_clean_store_days,
        cast(null as integer) as on_injected_store_days
    from evaluation_sets,
        unnest(json_keys(figures -> 'scored_rules')) as rules(rule_id)

),

unscored as (

    select
        evaluation_set,
        rule_id,
        'unscored' as rule_group,
        cast(figures -> 'unscored_rules' -> rule_id ->> 'flagged_store_days' as integer)
            as flagged_store_days,
        cast(null as integer) as target_store_days,
        cast(null as integer) as true_positives,
        cast(null as integer) as false_positives,
        cast(null as double) as recall,
        cast(figures -> 'unscored_rules' -> rule_id ->> 'on_clean_store_days' as integer)
            as on_clean_store_days,
        cast(figures -> 'unscored_rules' -> rule_id ->> 'on_injected_store_days' as integer)
            as on_injected_store_days
    from evaluation_sets,
        unnest(json_keys(figures -> 'unscored_rules')) as rules(rule_id)

)

select * from scored
union all
select * from unscored
