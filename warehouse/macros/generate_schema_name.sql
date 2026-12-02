{#
    Use a model's configured schema name as it is (grocery_staging,
    marts) instead of dbt's default "<target schema>_<custom schema>", so
    the API and the platform check can name the schemas.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
