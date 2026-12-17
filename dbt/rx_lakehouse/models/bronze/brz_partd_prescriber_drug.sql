-- Bronze: raw columns plus load metadata, no business logic.
select
    *,
    current_timestamp as _bronze_loaded_at
from {{ source('raw', 'partd_prescriber_drug') }}
