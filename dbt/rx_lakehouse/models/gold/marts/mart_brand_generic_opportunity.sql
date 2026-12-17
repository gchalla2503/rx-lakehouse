-- Estimated savings if brand-name claims were filled at the generic's average cost per claim.
-- Only molecules where a generic version actually appears in the data are included.
with by_version as (
    select
        f.data_year,
        d.generic_name,
        d.is_generic,
        sum(f.total_claims)    as claims,
        sum(f.total_drug_cost) as cost
    from {{ ref('fct_prescriptions') }} f
    join {{ ref('dim_drug') }} d using (drug_key)
    group by 1, 2, 3
),

pivoted as (
    select
        data_year,
        generic_name,
        sum(case when not is_generic then claims end) as brand_claims,
        sum(case when not is_generic then cost end)   as brand_cost,
        sum(case when is_generic then claims end)     as generic_claims,
        sum(case when is_generic then cost end)       as generic_cost
    from by_version
    group by 1, 2
)

select
    data_year,
    generic_name,
    brand_claims,
    brand_cost,
    generic_claims,
    generic_cost,
    round(brand_cost / brand_claims, 2)     as brand_cost_per_claim,
    round(generic_cost / generic_claims, 2) as generic_cost_per_claim,
    round(greatest(brand_cost - brand_claims * (generic_cost / generic_claims), 0), 2) as estimated_savings,
    round(brand_claims * 1.0 / (brand_claims + generic_claims), 4) as brand_share_of_claims
from pivoted
where brand_claims > 0 and generic_claims > 0
