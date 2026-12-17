{% snapshot snap_prescriber %}
{{ config(
    target_schema='silver',
    unique_key='npi',
    strategy='check',
    check_cols=['provider_name', 'primary_taxonomy', 'practice_state', 'practice_zip']
) }}
-- SCD Type 2 history of prescriber attributes from NPPES.
select npi, provider_name, primary_taxonomy, practice_state, practice_zip
from {{ source('raw', 'nppes_provider') }}
{% endsnapshot %}
