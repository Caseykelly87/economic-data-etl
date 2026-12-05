{#
    The comparison periods for a data window, the same rule the API and
    the portal have always used:

    - recent: the latest three complete months of the window. A month is
      complete when the data reaches its last day.
    - pop: the same number of months immediately before recent.
    - yoy: the same calendar months one year before recent.

    With fewer than six complete months recent shrinks to half of them;
    with fewer than two, recent is the whole window and there are no
    comparisons. A comparison that would start before the window's first
    date is left out.

    `windows` names a relation with window_start and window_end; `keys`
    are columns passed through to each output row. Output: the keys,
    period ('recent', 'pop' or 'yoy'), period_start, period_end.
    Months are counted as year * 12 + month - 1.
#}

{% macro month_first_day(index) -%}
    make_date(({{ index }}) / 12, ({{ index }}) % 12 + 1, 1)
{%- endmacro %}

{% macro month_last_day(index) -%}
    cast({{ month_first_day(index) }} + interval '1 month - 1 day' as date)
{%- endmacro %}

{% macro comparison_periods(windows, keys=[]) -%}
    {%- set passed = keys | join(', ') ~ (', ' if keys else '') -%}
    with month_indexes as (

        select
            {{ passed }}
            window_start,
            window_end,
            cast(extract(year from window_start) * 12 + extract(month from window_start) - 1
                as integer) as start_index,
            -- the last complete month: the end's own month only when the
            -- window reaches its last day
            cast(extract(year from window_end) * 12 + extract(month from window_end) - 1
                as integer)
                - case
                    when window_end = cast(date_trunc('month', window_end)
                        + interval '1 month - 1 day' as date) then 0
                    else 1
                end as end_index
        from {{ windows }}
        where window_start is not null
            and window_end is not null
            and window_end >= window_start

    ),

    sized as (

        select
            *,
            case
                when {{ month_last_day('end_index') }} < window_start then 0
                else end_index - start_index + 1
            end as complete_months
        from month_indexes

    ),

    split as (

        select
            *,
            least(3, complete_months / 2) as period_months,
            end_index - least(3, complete_months / 2) + 1 as recent_first
        from sized
        where complete_months >= 2

    ),

    candidates as (

        select {{ passed }} window_start,
            'recent' as period, window_start as period_start, window_end as period_end
        from sized
        where complete_months < 2

        union all

        select {{ passed }} window_start,
            'recent', {{ month_first_day('recent_first') }}, {{ month_last_day('end_index') }}
        from split

        union all

        select {{ passed }} window_start,
            'pop', {{ month_first_day('recent_first - period_months') }},
            {{ month_last_day('recent_first - 1') }}
        from split

        union all

        select {{ passed }} window_start,
            'yoy', {{ month_first_day('recent_first - 12') }},
            {{ month_last_day('end_index - 12') }}
        from split

    )

    select
        {{ passed }}
        cast(period as text) as period,
        period_start,
        period_end
    from candidates
    where period = 'recent' or period_start >= window_start
{%- endmacro %}
