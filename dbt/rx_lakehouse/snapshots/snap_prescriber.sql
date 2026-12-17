{% snapshot snap_prescriber %}
{{ config(
    target_schema='silver',
    unique_key='npi',
    strategy='check',
    check_cols=['provider_name', 'credential', 'primary_taxonomy_code', 'practice_city', 'practice_state', 'practice_zip', 'deactivation_date'],
    invalidate_hard_deletes=False
) }}
-- SCD Type 2 history of NPPES prescriber attributes. Each weekly NPPES file that changes
-- an address, specialty or status closes the old version and opens a new one.
with latest as (
    select
        npi,
        coalesce(nullif(trim(cast(organization_name as varchar)), ''), trim(first_name) || ' ' || trim(last_name)) as provider_name,
        nullif(trim(cast(credential as varchar)), '')            as credential,
        primary_taxonomy_code,
        trim(practice_city)                      as practice_city,
        upper(trim(practice_state))             as practice_state,
        left(cast(practice_zip as varchar), 5)  as practice_zip,
        nullif(cast(deactivation_date as varchar), '') as deactivation_date,
        row_number() over (partition by npi order by _ingested_at desc) as rn
    from {{ ref('brz_nppes_provider') }}
)
select * exclude (rn) from latest where rn = 1
{% endsnapshot %}
