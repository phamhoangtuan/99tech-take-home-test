-- Cleaned, typed, deduplicated order CDC events: one row per event_id.
-- Timestamps are UTC-naive. Delete events keep op = 'd' with NULL attributes.

SELECT
    event_id,
    CAST(kafka_offset AS BIGINT) AS kafka_offset,
    LOWER(TRIM(op)) AS op,
    CAST(lsn AS BIGINT) AS lsn,
    {{ utc_timestamp('source_ts') }} AS source_ts,
    {{ utc_timestamp('ingested_at') }} AS ingested_at,
    CAST(id AS BIGINT) AS id,
    CAST(NULLIF(TRIM(user_id), '') AS BIGINT) AS user_id,
    NULLIF(TRIM(status), '') AS status,
    {{ utc_timestamp('created_at') }} AS created_at,
    {{ utc_timestamp('updated_at') }} AS updated_at,
    _batch,
    _loaded_at
FROM {{ source('raw', 'cdc_orders') }}
-- The same event_id can be delivered more than once (within and across
-- batches) with the same payload; keep one deterministically.
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY event_id
    ORDER BY _loaded_at, CAST(kafka_offset AS BIGINT)
) = 1
