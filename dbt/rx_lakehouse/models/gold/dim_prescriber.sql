-- Gold: SCD Type 2 prescriber dimension from the NPPES snapshot.
select
    {{ dbt_utils.generate_surrogate_key(['npi', 'dbt_valid_from']) }} as prescriber_sk,
    npi,
    provider_name,
    credential,
    primary_taxonomy_code,
    practice_city,
    practice_state,
    practice_zip,
    deactivation_date is not null                      as is_deactivated,
    dbt_valid_from                                     as valid_from,
    coalesce(dbt_valid_to, cast('9999-12-31' as timestamp)) as valid_to,
    dbt_valid_to is null                               as is_current
from {{ ref('snap_prescriber') }}
