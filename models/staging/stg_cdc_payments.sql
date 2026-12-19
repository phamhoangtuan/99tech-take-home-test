-- Cleaned, typed, deduplicated payment CDC events: one row per event_id.
-- Timestamps are UTC-naive; amount is in cents (amount_cents); gateway is
-- NULL for batch 1 events because the source added the column in batch 2.

select
    event_id,
    cast(kafka_offset as bigint) as kafka_offset,
    lower(trim(op)) as op,
    cast(lsn as bigint) as lsn,
    {{ utc_timestamp('source_ts') }} as source_ts,
    {{ utc_timestamp('ingested_at') }} as ingested_at,
    cast(id as bigint) as id,
    cast(order_id as bigint) as order_id,
    nullif(trim(payment_method), '') as payment_method,
    cast(nullif(trim(amount), '') as bigint) as amount_cents,
    nullif(trim(status), '') as status,
    {{ utc_timestamp('created_at') }} as created_at,
    {{ utc_timestamp('updated_at') }} as updated_at,
    nullif(trim(gateway), '') as gateway,
    _batch,
    _loaded_at
from {{ source('raw', 'cdc_payments') }}
qualify row_number() over (
    partition by event_id
    order by _loaded_at, cast(kafka_offset as bigint)
) = 1
