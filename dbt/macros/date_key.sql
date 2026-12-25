{#
    Smart integer key for dim_dates: 2025-06-29 -> 20250629.
    Pass `unknown_key=-1` to map NULL dates cleanly to dim_dates' Unknown member.
#}
{% macro date_key(column, unknown_key=none) -%}
    {%- if unknown_key is none -%}
        cast(to_char({{ column }}, 'YYYYMMDD') as integer)
    {%- else -%}
        coalesce(cast(to_char({{ column }}, 'YYYYMMDD') as integer), {{ unknown_key }})
    {%- endif -%}
{%- endmacro %}
