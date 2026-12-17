{% macro drug_key(generic_col, brand_col) -%}
    {{ dbt_utils.generate_surrogate_key(["lower(trim(" ~ generic_col ~ "))", "lower(trim(" ~ brand_col ~ "))"]) }}
{%- endmacro %}
