{% macro generate_schema_name(custom_schema_name, node) -%}
    {#- Use bronze/silver/gold/raw as-is instead of prefixing the target schema. -#}
    {%- if custom_schema_name is none -%}{{ target.schema }}{%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
