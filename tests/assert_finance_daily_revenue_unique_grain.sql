-- The revenue mart must have one row per order_date x payment_method.

SELECT
    order_date,
    payment_method,
    COUNT(*) AS row_count
FROM {{ ref('finance_daily_revenue') }}
GROUP BY order_date, payment_method
HAVING COUNT(*) > 1
