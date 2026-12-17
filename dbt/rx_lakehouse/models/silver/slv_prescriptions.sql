{{ config(unique_key=['npi', 'drug_key', 'data_year'], incremental_strategy='delete+insert') }}

-- Silver: typed, deduplicated prescriber x drug x year claims.
with src as (
    select
        cast(prscrbr_npi as varchar)              as npi,
        lower(trim(gnrc_name))                     as generic_name,
        lower(trim(brnd_name))                     as brand_name,
        {{ dbt_utils.generate_surrogate_key(['gnrc_name', 'brnd_name']) }} as drug_key,
        cast(data_year as integer)                 as data_year,
        cast(tot_clms as integer)                  as total_claims,
        cast(tot_30day_fills as numeric(18, 2))    as total_30day_fills,
        cast(tot_drug_cst as numeric(18, 2))       as total_drug_cost,
        cast(tot_benes as integer)                 as total_beneficiaries,
        _ingested_at
    from {{ ref('brz_partd_prescriber_drug') }}
    {% if is_incremental() %}
    where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
)
select * from src
qualify row_number() over (partition by npi, drug_key, data_year order by _ingested_at desc) = 1
