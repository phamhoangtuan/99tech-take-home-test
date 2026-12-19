-- Cleaned, typed, deduplicated order CDC events: one row per event_id.
-- Timestamps are UTC-naive. Delete events keep op = 'd' with NULL attributes.

select
    event_id,
    cast(kafka_offset as bigint) as kafka_offset,
    lower(trim(op)) as op,
    cast(lsn as bigint) as lsn,
    {{ utc_timestamp('source_ts') }} as source_ts,
    {{ utc_timestamp('ingested_at') }} as ingested_at,
    cast(id as bigint) as id,
    cast(nullif(trim(user_id), '') as bigint) as user_id,
    nullif(trim(status), '') as status,
    {{ utc_timestamp('created_at') }} as created_at,
    {{ utc_timestamp('updated_at') }} as updated_at,
    _batch,
    _loaded_at
from {{ source('raw', 'cdc_orders') }}
-- The same event_id can be delivered more than once (within and across
-- batches) with the same payload; keep one deterministically.
qualify row_number() over (
    partition by event_id
    order by _loaded_at, cast(kafka_offset as bigint)
) = 1
