-- The incremental payments model must equal recomputing the latest state
-- from the full deduplicated event history.

WITH expected AS (

    SELECT
        id,
        ARG_MAX(order_id, lsn) FILTER (WHERE op <> 'd') AS order_id,
        ARG_MAX(payment_method, lsn) FILTER (WHERE op <> 'd') AS payment_method,
        ARG_MAX(amount_cents, lsn) FILTER (WHERE op <> 'd') AS amount_cents,
        ARG_MAX(status, lsn) FILTER (WHERE op <> 'd') AS status,
        ARG_MAX(gateway, lsn) FILTER (WHERE op <> 'd') AS gateway,
        ARG_MAX(created_at, lsn) FILTER (WHERE op <> 'd') AS created_at,
        ARG_MAX(updated_at, lsn) FILTER (WHERE op <> 'd') AS updated_at,
        ARG_MAX(event_id, lsn) AS last_event_id,
        ARG_MAX(op, lsn) AS last_op,
        MAX(lsn) AS last_lsn,
        ARG_MAX(source_ts, lsn) AS last_source_ts
    FROM {{ ref('stg_cdc_payments') }}
    GROUP BY id

)

SELECT
    expected.last_event_id AS expected_last_event_id,
    payments.last_event_id AS actual_last_event_id,
    COALESCE(expected.id, payments.id) AS id
FROM expected
FULL OUTER JOIN {{ ref('payments') }} AS payments
    ON expected.id = payments.id
WHERE
    expected.id IS NULL
    OR payments.id IS NULL
    OR payments.order_id IS DISTINCT FROM expected.order_id
    OR payments.payment_method IS DISTINCT FROM expected.payment_method
    OR payments.amount_cents IS DISTINCT FROM expected.amount_cents
    OR payments.status IS DISTINCT FROM expected.status
    OR payments.gateway IS DISTINCT FROM expected.gateway
    OR payments.created_at IS DISTINCT FROM expected.created_at
    OR payments.updated_at IS DISTINCT FROM expected.updated_at
    OR payments.is_deleted IS DISTINCT FROM (expected.last_op = 'd')
    OR payments.last_event_id IS DISTINCT FROM expected.last_event_id
    OR payments.last_op IS DISTINCT FROM expected.last_op
    OR payments.last_lsn IS DISTINCT FROM expected.last_lsn
    OR payments.last_source_ts IS DISTINCT FROM expected.last_source_ts
