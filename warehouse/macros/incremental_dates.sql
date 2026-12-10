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
    landing load the build reads (landing_load_id), which the build then
    writes to marts.mart_builds (record_mart_build below).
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


{#- The newest landing load an incremental mart has already built: its
    own max(load_id), or with from_builds its row in marts.mart_builds,
    which also moves on a load that brought the mart no rows. A table
    built before mart_builds existed carried that value in a
    source_load_id column, read for that one build. -#}
{% macro watermark_sql(from_builds=false) -%}
    {%- if from_builds -%}
    {%- set existing = adapter.get_columns_in_relation(this) | map(attribute='name') | list -%}
    select coalesce(
        (select source_load_id from {{ mart_builds_relation() }}
         where mart_name = '{{ this.identifier }}'),
        {% if 'source_load_id' in existing -%}
        (select max(source_load_id) from {{ this }}),
        {% endif -%}
        (select max(load_id) from {{ this }}),
        0
    ) as load_id
    {%- else -%}
    select coalesce(max(load_id), 0) as load_id from {{ this }}
    {%- endif -%}
{%- endmacro %}


{#- One row per date to rebuild, each carrying the landing load the
    build reads (one row with a null date when nothing changed), worked
    out in a single statement so the dates and the load come from the
    same snapshot. -#}
{% macro changed_dates_sql(trailing_days=0, watermark_from_builds=false) -%}
    with watermark as (

        {{ watermark_sql(watermark_from_builds) }}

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
    it does nothing and the model selects every date. A mart whose
    watermark comes from mart_builds drops the per-row source_load_id
    column an earlier version stamped on every row, once its value has
    been read. -#}
{% macro prepare_date_rebuild(trailing_days=0, watermark_from_builds=false) -%}
    {% if is_incremental() -%}
    create temporary table {{ build_dates_relation() }} on commit drop as
    {{ changed_dates_sql(trailing_days, watermark_from_builds) }};
    {% if watermark_from_builds -%}
    alter table {{ this }} drop column if exists source_load_id;
    {% endif -%}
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


{#- marts.mart_builds: one row per serving mart, written by the mart's own
    build (post-hook): the landing load the mart reflects and when it was
    built. A reader compares the value with max(load_id) of
    grocery.store_daily_metrics; a build that stopped before the mart
    leaves its row, and so shows the mart is behind. One row per mart, so
    recording it never touches the mart's own rows. Created by the
    project's on-run-start hook. -#}
{% macro mart_builds_relation() -%}
    marts.mart_builds
{%- endmacro %}


{% macro create_mart_builds() -%}
    create schema if not exists marts;
    create table if not exists {{ mart_builds_relation() }} (
        mart_name text primary key,
        source_load_id bigint,
        built_at timestamptz not null
    )
{%- endmacro %}


{#- Post-hook: record the landing load the mart was built from.
    source_load_sql is a scalar query; null when the landing tables are
    empty. -#}
{% macro record_mart_build(source_load_sql) -%}
    insert into {{ mart_builds_relation() }} (mart_name, source_load_id, built_at)
    values ('{{ this.identifier }}', ({{ source_load_sql }}), now())
    on conflict (mart_name) do update
    set source_load_id = excluded.source_load_id, built_at = excluded.built_at
{%- endmacro %}


{#- Post-hook for a serving mart that carries source_load_id on its rows
    (rebuilt in full, so every row holds the same value). -#}
{% macro record_mart_build_from_rows() -%}
    {{ record_mart_build('select max(source_load_id) from ' ~ this) }}
{%- endmacro %}


{#- The landing load another mart's last build recorded, for a serving
    mart that reads it (it reflects the oldest of its inputs). -#}
{% macro recorded_load_id(mart_name) -%}
    (select source_load_id from {{ mart_builds_relation() }} where mart_name = '{{ mart_name }}')
{%- endmacro %}
