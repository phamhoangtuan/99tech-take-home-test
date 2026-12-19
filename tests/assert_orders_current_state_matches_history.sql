-- The incremental orders model must equal recomputing the latest state
-- (highest lsn per id, deletes flagged, last non-delete attributes kept)
-- from the full deduplicated event history.

WITH expected AS (

    SELECT
        id,
        ARG_MAX(user_id, lsn) FILTER (WHERE op <> 'd') AS user_id,
        ARG_MAX(status, lsn) FILTER (WHERE op <> 'd') AS status,
        ARG_MAX(created_at, lsn) FILTER (WHERE op <> 'd') AS created_at,
        ARG_MAX(updated_at, lsn) FILTER (WHERE op <> 'd') AS updated_at,
        ARG_MAX(event_id, lsn) AS last_event_id,
        ARG_MAX(op, lsn) AS last_op,
        MAX(lsn) AS last_lsn,
        ARG_MAX(source_ts, lsn) AS last_source_ts
    FROM {{ ref('stg_cdc_orders') }}
    GROUP BY id

)

SELECT
    expected.last_event_id AS expected_last_event_id,
    orders.last_event_id AS actual_last_event_id,
    COALESCE(expected.id, orders.id) AS id
FROM expected
FULL OUTER JOIN {{ ref('orders') }} AS orders
    ON expected.id = orders.id
WHERE
    expected.id IS NULL
    OR orders.id IS NULL
    OR orders.user_id IS DISTINCT FROM expected.user_id
    OR orders.status IS DISTINCT FROM expected.status
    OR orders.created_at IS DISTINCT FROM expected.created_at
    OR orders.updated_at IS DISTINCT FROM expected.updated_at
    OR orders.is_deleted IS DISTINCT FROM (expected.last_op = 'd')
    OR orders.last_event_id IS DISTINCT FROM expected.last_event_id
    OR orders.last_op IS DISTINCT FROM expected.last_op
    OR orders.last_lsn IS DISTINCT FROM expected.last_lsn
    OR orders.last_source_ts IS DISTINCT FROM expected.last_source_ts
