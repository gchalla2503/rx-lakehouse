-- Gold fact: grain = prescriber (NPI) x drug x year.
select
    p.npi,
    p.drug_key,
    p.data_year,
    p.total_claims,
    p.total_30day_fills,
    p.total_drug_cost,
    p.total_beneficiaries,
    p.total_drug_cost / nullif(p.total_claims, 0) as cost_per_claim
from {{ ref('slv_prescriptions') }} p
