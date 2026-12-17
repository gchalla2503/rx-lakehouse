# Data dictionary

| Model | Grain | Key columns | Description |
|---|---|---|---|
| fct_prescriptions | NPI × drug × year | npi, drug_key, data_year | Claims, fills, cost, beneficiaries |
| dim_prescriber | NPI × validity period | npi, valid_from | SCD2 prescriber attributes |
| dim_drug | drug_key | drug_key | Brand/generic names, openFDA pharm class |
| _TBD_ | | | |
