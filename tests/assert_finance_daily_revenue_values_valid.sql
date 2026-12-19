-- Daily revenue rows must be sensible: a date/method row cannot have a
-- negative total or a non-positive order count. (Individual payments can be
-- negative adjustment rows; Finance includes them in the sum.)
SELECT
    order_date,
    payment_method,
    order_count,
    amount
FROM {{ ref('finance_daily_revenue') }}
WHERE
    amount < 0
    OR order_count <= 0
