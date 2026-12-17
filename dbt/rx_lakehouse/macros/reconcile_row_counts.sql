{% test reconcile_row_counts(model, compare_model, tolerance_pct=0) %}
-- Fails when the row counts of two relations differ by more than tolerance_pct.
-- Used to prove that deduplication in silver removed only true duplicates from bronze.
with a as (select count(*) as n from {{ model }}),
     b as (select count(*) as n from {{ compare_model }} as compare_rel)
select a.n as model_rows, b.n as compare_rows
from a cross join b
where abs(a.n - b.n) > b.n * {{ tolerance_pct }} / 100.0
{% endtest %}
