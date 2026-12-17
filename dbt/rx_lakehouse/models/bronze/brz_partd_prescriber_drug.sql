-- Bronze: raw Part D rows, untouched except for consistent timestamp typing.
select
    * exclude (_ingested_at),
    cast(_ingested_at as timestamp) as _ingested_at
from {{ source('raw', 'partd_prescriber_drug') }}
