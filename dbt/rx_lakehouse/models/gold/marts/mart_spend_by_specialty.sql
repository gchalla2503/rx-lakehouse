-- Spend, claims and generic dispensing rate by specialty, state and year.
select
    data_year,
    prescriber_type,
    prescriber_state,
    count(distinct npi)                                              as prescribers,
    sum(total_claims)                                                as total_claims,
    sum(total_drug_cost)                                             as total_drug_cost,
    round(sum(total_drug_cost) / nullif(count(distinct npi), 0), 2)  as cost_per_prescriber,
    round(sum(case when is_generic then total_claims else 0 end) * 1.0
          / nullif(sum(total_claims), 0), 4)                         as generic_claim_rate
from {{ ref('fct_prescriptions') }}
group by 1, 2, 3
