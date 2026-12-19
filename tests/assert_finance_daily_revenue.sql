-- Data-quality assertions for finance_daily_revenue: grain, values and
-- reconciliation with Finance's reference CSV over 2018-04-10..16.
-- Reconciliation activates once orders through 2018-04-16 have landed;
-- under-counts on 2018-04-13 are tolerated (documented payments CDC gap).
-- Returns (check_name, record_key) for each violation.

WITH finance AS (
    SELECT * FROM {{ ref('stg_finance_daily_revenue') }}
),

mart AS (
    SELECT * FROM {{ ref('finance_daily_revenue') }}
    WHERE order_date BETWEEN DATE '2018-04-10' AND DATE '2018-04-16'
),

period_loaded AS (
    SELECT
        MAX(CAST(created_at AS DATE)) >= (
            SELECT MAX(finance.order_date) FROM finance
        ) AS is_loaded
    FROM {{ ref('orders') }}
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
            diffs.order_date <> DATE '2018-04-13'
            OR COALESCE(diffs.mart_orders, 0) > diffs.finance_orders
            OR COALESCE(diffs.mart_amount, 0) > diffs.finance_amount
        )
)

SELECT * FROM checks
