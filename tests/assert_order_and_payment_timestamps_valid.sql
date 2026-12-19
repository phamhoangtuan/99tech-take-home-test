-- Current-state records must have coherent timestamps: updated_at is never
-- before created_at, and live records have both timestamps.

SELECT
    'orders' AS entity,
    id,
    created_at,
    updated_at
FROM {{ ref('orders') }}
WHERE
    updated_at < created_at
    OR (
        NOT is_deleted
        AND (created_at IS NULL OR updated_at IS NULL)
    )

UNION ALL

SELECT
    'payments' AS entity,
    id,
    created_at,
    updated_at
FROM {{ ref('payments') }}
WHERE
    updated_at < created_at
    OR created_at IS NULL
    OR updated_at IS NULL
