{#
    The serving marts round once, on the final figure, in exact decimal
    arithmetic: money to 2 decimals, ratios to 6, half away from zero
    (Postgres round on numeric). The result is stored as double precision,
    the type the landing tables and the API use for money and rates.
#}

{% macro money(expression) -%}
    cast(round({{ expression }}, 2) as double precision)
{%- endmacro %}

{% macro ratio(expression) -%}
    cast(round({{ expression }}, 6) as double precision)
{%- endmacro %}

{#- part / whole as a ratio, 0 when whole is 0 (a share of nothing). -#}
{% macro share(part, whole) -%}
    case when {{ whole }} = 0 then 0.0 else {{ ratio('(' ~ part ~ ') / (' ~ whole ~ ')') }} end
{%- endmacro %}
