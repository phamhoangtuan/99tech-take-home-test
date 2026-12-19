-- Data-quality assertions for CDC events and current-state marts.
-- Returns (check_name, record_key) for each violation.

WITH checks AS (
    SELECT
        'cdc_ingested_before_source' AS check_name,
        event_id AS record_key
    FROM {{ ref('stg_cdc_orders') }}
    WHERE ingested_at < source_ts
    UNION ALL
    SELECT
        'cdc_ingested_before_source' AS check_name,
        event_id AS record_key
    FROM {{ ref('stg_cdc_payments') }}
    WHERE ingested_at < source_ts
    UNION ALL
    SELECT
        'order_timestamps_invalid' AS check_name,
        CAST(id AS VARCHAR) AS record_key
    FROM {{ ref('orders') }}
    WHERE
        updated_at < created_at
        OR (
            NOT is_deleted
            AND (created_at IS NULL OR updated_at IS NULL)
        )
    UNION ALL
    SELECT
        'payment_timestamps_invalid' AS check_name,
        CAST(id AS VARCHAR) AS record_key
    FROM {{ ref('payments') }}
    WHERE
        updated_at < created_at
        OR created_at IS NULL
        OR updated_at IS NULL
    -- Separate CDC streams: enforce payment -> order only after the full
    -- 2018-04-10..16 reference period has landed.
    UNION ALL
    SELECT
        'payment_missing_order' AS check_name,
        CAST(payments.id AS VARCHAR) AS record_key
    FROM {{ ref('payments') }} AS payments
    LEFT JOIN {{ ref('orders') }} AS orders
        ON payments.order_id = orders.id
    WHERE
        orders.id IS NULL
        AND (
            SELECT MAX(CAST(all_orders.created_at AS DATE))
            FROM {{ ref('orders') }} AS all_orders
        ) >= DATE '2018-04-16'
    UNION ALL
    SELECT
        'undocumented_unknown_customer' AS check_name,
        CAST(orders.id AS VARCHAR) AS record_key
    FROM {{ ref('orders') }} AS orders
    LEFT JOIN {{ ref('int_customers_current') }} AS customers
        ON orders.user_id = customers.id
    WHERE
        orders.user_id IS NOT NULL
        AND customers.id IS NULL
        AND orders.user_id NOT IN (900, 901, 902)
    UNION ALL
    SELECT
        'orders_current_state_mismatch' AS check_name,
        CAST(id AS VARCHAR) AS record_key
    FROM (
        {{ assert_current_state_matches_history(
            'stg_cdc_orders',
            'orders',
            ['user_id', 'status', 'created_at', 'updated_at']
        ) }}
    ) AS bad_orders
    UNION ALL
    SELECT
        'payments_current_state_mismatch' AS check_name,
        CAST(id AS VARCHAR) AS record_key
    FROM (
        {{ assert_current_state_matches_history(
            'stg_cdc_payments',
            'payments',
            ['order_id', 'payment_method', 'amount_cents', 'status',
             'gateway', 'created_at', 'updated_at']
        ) }}
    ) AS bad_payments
)

SELECT * FROM checks
