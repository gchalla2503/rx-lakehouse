-- Year-over-year change in claims and cost per molecule (generic name).
with yearly as (
    select
        d.generic_name,
        d.pharm_class,
        f.data_year,
        sum(f.total_claims)    as total_claims,
        sum(f.total_drug_cost) as total_drug_cost
    from {{ ref('fct_prescriptions') }} f
    join {{ ref('dim_drug') }} d using (drug_key)
    group by 1, 2, 3
)

select
    generic_name,
    pharm_class,
    data_year,
    total_claims,
    total_drug_cost,
    lag(total_drug_cost) over (partition by generic_name order by data_year) as prior_year_drug_cost,
    round(
        (total_drug_cost - lag(total_drug_cost) over (partition by generic_name order by data_year))
        / nullif(lag(total_drug_cost) over (partition by generic_name order by data_year), 0),
        4
    ) as yoy_cost_change_pct
from yearly
