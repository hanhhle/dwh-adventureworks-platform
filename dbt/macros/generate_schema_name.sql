{#
    In dev target: prefixes custom schemas with <target.schema>_ (e.g. dev_marts)
    so developer laptops never overwrite production BI tables.
    In prod target (Airflow): uses the bare custom schema name (`staging`, `intermediate`, `marts`)
    so Metabase (`analyst` role) always queries `marts.*`.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name == 'prod' -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
