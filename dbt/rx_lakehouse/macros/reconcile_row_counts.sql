{% test reconcile_row_counts(model, compare_model, tolerance_pct=0) %}
-- Fails when row counts between two relations differ by more than tolerance_pct.
with a as (select count(*) as n from {{ model }}),
     b as (select count(*) as n from {{ compare_model }})
select a.n as model_rows, b.n as compare_rows
from a cross join b
where abs(a.n - b.n) > b.n * {{ tolerance_pct }} / 100.0
{% endtest %}
