{# The median of an expression. Athena has no exact median, so it estimates one;
   DuckDB, used offline, computes it. #}
{% macro approx_median(expression) -%}
    {%- if target.type == 'duckdb' -%}
        median({{ expression }})
    {%- else -%}
        approx_percentile({{ expression }}, 0.5)
    {%- endif -%}
{%- endmacro %}
