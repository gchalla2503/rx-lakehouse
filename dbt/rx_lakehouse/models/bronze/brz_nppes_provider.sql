select
    * exclude (_ingested_at),
    cast(_ingested_at as timestamp) as _ingested_at
from {{ source('raw', 'nppes_provider') }}
