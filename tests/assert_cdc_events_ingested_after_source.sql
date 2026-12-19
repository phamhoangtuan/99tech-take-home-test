-- An event cannot land in the warehouse before it happened in the source.

SELECT
    'orders' AS source_table,
    event_id,
    source_ts,
    ingested_at
FROM {{ ref('stg_cdc_orders') }}
WHERE ingested_at < source_ts

UNION ALL

SELECT
    'payments' AS source_table,
    event_id,
    source_ts,
    ingested_at
FROM {{ ref('stg_cdc_payments') }}
WHERE ingested_at < source_ts
