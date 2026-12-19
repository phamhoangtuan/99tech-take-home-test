-- Cleaned, typed, deduplicated payment CDC events: one row per event_id.
-- Timestamps are UTC-naive; amount is in cents (amount_cents); gateway is
-- NULL for batch 1 events because the source added the column in batch 2.

SELECT
    event_id,
    CAST(kafka_offset AS BIGINT) AS kafka_offset,
    LOWER(TRIM(op)) AS op,
    CAST(lsn AS BIGINT) AS lsn,
    {{ utc_timestamp('source_ts') }} AS source_ts,
    {{ utc_timestamp('ingested_at') }} AS ingested_at,
    CAST(id AS BIGINT) AS id,
    CAST(order_id AS BIGINT) AS order_id,
    NULLIF(TRIM(payment_method), '') AS payment_method,
    CAST(NULLIF(TRIM(amount), '') AS BIGINT) AS amount_cents,
    NULLIF(TRIM(status), '') AS status,
    {{ utc_timestamp('created_at') }} AS created_at,
    {{ utc_timestamp('updated_at') }} AS updated_at,
    NULLIF(TRIM(gateway), '') AS gateway,
    _batch,
    _loaded_at
FROM {{ source('raw', 'cdc_payments') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY event_id
    ORDER BY _loaded_at, CAST(kafka_offset AS BIGINT)
) = 1
