-- Finance's reference revenue, typed for reconciliation tests.

SELECT
    CAST(order_date AS DATE) AS order_date,
    CAST(TRIM(payment_method) AS VARCHAR) AS payment_method,
    CAST(order_count AS INTEGER) AS order_count,
    CAST(amount AS DECIMAL(18, 2)) AS amount
FROM {{ source('raw', 'finance_daily_revenue') }}
