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
    must not work it out separately. The same statement records the
    landing load the build reads (landing_load_id), which exception_list
    stores as source_load_id.
#}

{% macro build_dates_relation() -%}
    {{ this.identifier }}__build_dates
{%- endmacro %}


{#- The landing load the build reads: max(load_id) of the store landing
    rows. Every load, a new business date or a date loaded again, writes
    store rows under a new, higher run id, so this moves on every load. -#}
{% macro landing_load_id() -%}
    (select max(load_id) from {{ ref('stg_store_daily_metrics') }})
{%- endmacro %}


{#- One row per date to rebuild, each carrying the landing load the
    build reads (one row with a null date when nothing changed), worked
    out in a single statement so the dates and the load come from the
    same snapshot. watermark_column is the mart column holding the newest
    load already built. -#}
{% macro changed_dates_sql(trailing_days=0, watermark_column='load_id') -%}
    {#- A table built before the watermark column existed falls back to
        load_id for this one build; the column is added during it. -#}
    {%- set existing = adapter.get_columns_in_relation(this) | map(attribute='name') | list -%}
    {%- set watermark = watermark_column if watermark_column in existing else 'load_id' -%}
    with watermark as (

        select coalesce(max({{ watermark }}), 0) as load_id from {{ this }}

    ),

    landing as (

        select {{ landing_load_id() }} as source_load_id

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

    ),

    dates as (

        {% if trailing_days > 0 -%}
        select distinct cast(changed.date + offsets.days_after as date) as date
        from changed
        cross join generate_series(0, {{ trailing_days }}) as offsets(days_after)
        {%- else -%}
        select date from changed
        {%- endif %}

    )

    select dates.date, landing.source_load_id
    from landing
    left join dates on true
{%- endmacro %}


{#- Pre-hook for an incremental mart keyed by date: record the dates to
    rebuild, then delete their rows. On a first build or a full refresh
    it does nothing and the model selects every date. -#}
{% macro prepare_date_rebuild(trailing_days=0, watermark_column='load_id') -%}
    {% if is_incremental() -%}
    create temporary table {{ build_dates_relation() }} on commit drop as
    {{ changed_dates_sql(trailing_days, watermark_column) }};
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


{#- The landing load an incremental mart's rows are built from: the value
    recorded with the dates to rebuild, or, on a full build, read now. -#}
{% macro build_source_load_id() -%}
    {% if is_incremental() -%}
    (select max(source_load_id) from {{ build_dates_relation() }})
    {%- else -%}
    {{ landing_load_id() }}
    {%- endif %}
{%- endmacro %}


{#- Post-hook: after an incremental build every row carries the landing
    load the mart now reflects, so one value tells a reader how current
    the whole table is, including after a build that inserted nothing. -#}
{% macro stamp_source_load_id() -%}
    {% if is_incremental() -%}
    update {{ this }}
    set source_load_id = {{ build_source_load_id() }}
    where source_load_id is distinct from {{ build_source_load_id() }}
    {%- else -%}
    select 1
    {%- endif %}
{%- endmacro %}
