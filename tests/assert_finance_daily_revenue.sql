-- Data-quality assertions for finance_daily_revenue: grain, values and
-- reconciliation with Finance's reference CSV.
-- Reconciliation activates once orders through the Finance max date land.
-- Under-counts on a date covered by an active (unexpired, unresolved) CDC gap
-- exception are tolerated; everything else fails. Returns (check_name,
-- record_key) for each violation.

{% set as_of = var('reconciliation_as_of', none) %}

WITH finance AS (
    SELECT * FROM {{ ref('stg_finance_daily_revenue') }}
),

mart AS (
    SELECT * FROM {{ ref('finance_daily_revenue') }}
    WHERE order_date BETWEEN (
        SELECT MIN(finance.order_date) FROM finance
    ) AND (
        SELECT MAX(finance.order_date) FROM finance
    )
),

period_loaded AS (
    SELECT
        MAX(CAST(created_at AS DATE)) >= (
            SELECT MAX(finance.order_date) FROM finance
        ) AS is_loaded
    FROM {{ ref('orders') }}
),

active_exceptions AS (
    SELECT CAST(e.affected_finance_date AS DATE) AS finance_date
    FROM {{ ref('known_cdc_gaps') }} AS e
    WHERE
        e.stream = 'cdc_payments'
        AND CAST(e.expires_on AS DATE)
        >= {% if as_of %}DATE '{{ as_of }}'{% else %}CURRENT_DATE{% endif %}
        AND NOT EXISTS (
            SELECT 1
            FROM {{ ref('stg_cdc_payments') }} AS p
            WHERE
                p.source_ts >= CAST(e.gap_start_utc AS TIMESTAMP)
                AND p.source_ts <= CAST(e.gap_end_utc AS TIMESTAMP)
        )
),

diffs AS (
    SELECT
        finance.order_count AS finance_orders,
        mart.order_count AS mart_orders,
        finance.amount AS finance_amount,
        mart.amount AS mart_amount,
        COALESCE(finance.order_date, mart.order_date) AS order_date,
        COALESCE(finance.payment_method, mart.payment_method) AS payment_method
    FROM finance
    FULL OUTER JOIN mart
        ON
            finance.order_date = mart.order_date
            AND finance.payment_method = mart.payment_method
    WHERE
        finance.order_count IS DISTINCT FROM mart.order_count
        OR finance.amount IS DISTINCT FROM mart.amount
),

checks AS (
    SELECT
        'finance_duplicate_grain' AS check_name,
        CAST(order_date AS VARCHAR) || '|' || payment_method AS record_key
    FROM {{ ref('finance_daily_revenue') }}
    GROUP BY order_date, payment_method
    HAVING COUNT(*) > 1
    UNION ALL
    SELECT
        'finance_invalid_values' AS check_name,
        CAST(order_date AS VARCHAR) || '|' || payment_method AS record_key
    FROM {{ ref('finance_daily_revenue') }}
    WHERE
        amount < 0
        OR order_count <= 0
    UNION ALL
    SELECT
        'finance_reference_mismatch' AS check_name,
        COALESCE(CAST(diffs.order_date AS VARCHAR), '')
        || '|' || COALESCE(diffs.payment_method, '')
        || ' finance=' || CAST(diffs.finance_orders AS VARCHAR)
        || '/' || CAST(diffs.finance_amount AS VARCHAR)
        || ' mart=' || COALESCE(CAST(diffs.mart_orders AS VARCHAR), '-')
        || '/' || COALESCE(CAST(diffs.mart_amount AS VARCHAR), '-')
            AS record_key
    FROM diffs
    CROSS JOIN period_loaded
    WHERE
        period_loaded.is_loaded
        AND (
            NOT EXISTS (
                SELECT 1
                FROM active_exceptions AS e
                WHERE e.finance_date = diffs.order_date
            )
            OR COALESCE(diffs.mart_orders, 0) > diffs.finance_orders
            OR COALESCE(diffs.mart_amount, 0) > diffs.finance_amount
        )
)

SELECT * FROM checks
