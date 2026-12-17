-- Gold fact: grain = prescriber (NPI) x drug x data year.
-- Specialty and state are taken from the same Part D year (attribution "as of" that year);
-- current NPPES attributes are available through dim_prescriber (is_current).
select
    p.npi,
    p.drug_key,
    p.data_year,
    p.prescriber_type,
    p.prescriber_state,
    d.is_generic,
    p.total_claims,
    p.total_30day_fills,
    p.total_day_supply,
    p.total_drug_cost,
    p.total_beneficiaries,
    round(p.total_drug_cost / nullif(p.total_claims, 0), 2) as cost_per_claim
from {{ ref('slv_prescriptions') }} p
join {{ ref('dim_drug') }} d using (drug_key)
