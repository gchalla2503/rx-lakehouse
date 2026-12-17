-- Silver: prescriber attributes as reported by CMS for each Part D data year.
-- Specialty here is "as of that year", which is what spend should be attributed to.
with ranked as (
    select
        cast(prscrbr_npi as varchar)        as npi,
        cast(data_year as integer)          as data_year,
        trim(prscrbr_last_org_name)         as last_or_org_name,
        trim(prscrbr_first_name)            as first_name,
        trim(prscrbr_city)         as city,
        upper(trim(prscrbr_state_abrvtn))   as state,
        cast(prscrbr_state_fips as varchar) as state_fips,
        trim(prscrbr_type)                  as prescriber_type,
        row_number() over (
            partition by prscrbr_npi, data_year order by _ingested_at desc
        ) as rn
    from {{ ref('brz_partd_prescriber_drug') }}
)

select * exclude (rn)
from ranked
where rn = 1
