{{ config(
    materialized='incremental',
    unique_key=['npi', 'drug_key', 'data_year'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}

-- Silver: typed, deduplicated Part D claims at NPI x drug x year grain.
-- A data year can be reloaded (CMS republishes corrections); the latest load wins.
with src as (
    select
        cast(prscrbr_npi as varchar)                       as npi,
        {{ drug_key('gnrc_name', 'brnd_name') }}           as drug_key,
        cast(data_year as integer)                         as data_year,
        trim(prscrbr_type)                                 as prescriber_type,
        upper(trim(prscrbr_state_abrvtn))                  as prescriber_state,
        cast(tot_clms as integer)                          as total_claims,
        cast(tot_30day_fills as decimal(18, 2))            as total_30day_fills,
        cast(tot_day_suply as integer)                     as total_day_supply,
        cast(tot_drug_cst as decimal(18, 2))               as total_drug_cost,
        -- CMS suppresses beneficiary counts below 11; keep null rather than inventing a value
        cast(nullif(cast(tot_benes as varchar), '') as integer) as total_beneficiaries,
        _batch_id,
        _ingested_at
    from {{ ref('brz_partd_prescriber_drug') }}
    {% if is_incremental() %}
    where _ingested_at > (select coalesce(max(_ingested_at), cast('1900-01-01' as timestamp)) from {{ this }})
    {% endif %}
)

select *
from src
qualify row_number() over (
    partition by npi, drug_key, data_year
    order by _ingested_at desc, _batch_id desc
) = 1
