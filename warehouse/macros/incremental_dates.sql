{#
    Incremental marts rebuild whole dates. A date needs rebuilding when a
    run newer than the newest run already in the mart (its load_id
    watermark) has written it: a new business date, or an old date loaded
    again. The three daily landing tables are read together, so a date
    loaded again that now has no flags or no department rows is still
    found; store rows exist for every loaded date.

    The set is worked out once per build, before anything is deleted, and
    kept in a temporary table that both the delete (pre-hook) and the
    model's select read. Deleting first changes the watermark, so the two
    must not work it out separately.
#}

{% macro build_dates_relation() -%}
    {{ this.identifier }}__build_dates
{%- endmacro %}


{% macro changed_dates_sql(trailing_days=0) -%}
    with watermark as (

        select coalesce(max(load_id), 0) as load_id from {{ this }}

    ),

    changed as (

        select sales_date as date
        from {{ ref('stg_store_daily_metrics') }}
        where load_id > (select load_id from watermark)

        union

        select sales_date
        from {{ ref('stg_department_daily_metrics') }}
        where load_id > (select load_id from watermark)

        union

        select flag_date
        from {{ ref('stg_anomaly_flags') }}
        where load_id > (select load_id from watermark)

    )

    {% if trailing_days > 0 -%}
    select distinct cast(changed.date + offsets.days_after as date) as date
    from changed
    cross join generate_series(0, {{ trailing_days }}) as offsets(days_after)
    {%- else -%}
    select date from changed
    {%- endif %}
{%- endmacro %}


{#- Pre-hook for an incremental mart keyed by date: record the dates to
    rebuild, then delete their rows. On a first build or a full refresh
    it does nothing and the model selects every date. -#}
{% macro prepare_date_rebuild(trailing_days=0) -%}
    {% if is_incremental() -%}
    create temporary table {{ build_dates_relation() }} on commit drop as
    {{ changed_dates_sql(trailing_days) }};
    delete from {{ this }}
    where date in (select date from {{ build_dates_relation() }})
    {%- else -%}
    select 1
    {%- endif %}
{%- endmacro %}


{#- The filter an incremental mart's select applies, on a column holding
    the business date. -#}
{% macro rebuild_filter(column) -%}
    {% if is_incremental() -%}
    {{ column }} in (select date from {{ build_dates_relation() }})
    {%- else -%}
    true
    {%- endif %}
{%- endmacro %}
