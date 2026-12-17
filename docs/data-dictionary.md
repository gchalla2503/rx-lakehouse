# Data dictionary (gold layer)

## fct_prescriptions — one row per prescriber (NPI) × drug × data year
| Column | Type | Description |
|---|---|---|
| npi | varchar | National Provider Identifier of the prescriber |
| drug_key | varchar | Surrogate key of (generic name, brand name) → `dim_drug` |
| data_year | integer | Calendar year of the claims |
| prescriber_type | varchar | Specialty reported by CMS for that year |
| prescriber_state | varchar | Two-letter state for that year |
| is_generic | boolean | Claim is for a generic product |
| total_claims | integer | Part D claims incl. refills (CMS publishes rows with ≥ 11) |
| total_30day_fills | decimal | Claims standardized to 30-day fills |
| total_day_supply | integer | Total days' supply |
| total_drug_cost | decimal | Total drug cost paid, USD |
| total_beneficiaries | integer | Distinct beneficiaries; null when suppressed (< 11) |
| cost_per_claim | decimal | total_drug_cost / total_claims |

## dim_prescriber — SCD Type 2 from NPPES
| Column | Description |
|---|---|
| prescriber_sk | Surrogate key (npi + valid_from) |
| npi | National Provider Identifier |
| provider_name, credential | From NPPES |
| primary_taxonomy_code | NUCC taxonomy code flagged as primary (falls back to the first slot) |
| practice_city, practice_state, practice_zip | Practice location |
| is_deactivated | NPI has a deactivation date |
| valid_from, valid_to, is_current | SCD2 validity window |

## dim_drug
| Column | Description |
|---|---|
| drug_key | Surrogate key |
| generic_name, brand_name | As reported in Part D |
| is_generic | Brand name equals generic name |
| pharm_class | openFDA established pharmacologic class(es), 'Unknown' if no NDC match |
| labeler_name, ndc_product_count | From openFDA |

## Marts
| Model | Grain | Key measures |
|---|---|---|
| mart_spend_by_specialty | year × specialty × state | prescribers, total_claims, total_drug_cost, cost_per_prescriber, generic_claim_rate |
| mart_brand_generic_opportunity | year × molecule | brand/generic claims and cost, cost per claim, estimated_savings, brand_share_of_claims |
| mart_yoy_drug_trend | molecule × year | total_drug_cost, prior_year_drug_cost, yoy_cost_change_pct |
