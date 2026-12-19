-- Daily revenue by order date and payment method, following Finance's rules:
--   * order_date is the UTC date of the order's created_at
--   * only payments whose current status is success
--   * exclude orders whose current status is returned, deleted orders, and
--     orders placed by test customers
--   * order_count = distinct orders, amount = sum of payments in dollars
-- Grain: one row per (order_date, payment_method). An order can have
-- successful payments in more than one method (split payments), so it can be
-- counted once per method it used. Orders with an unknown customer are kept
-- (they are not test customers).

SELECT
    CAST(orders.created_at AS DATE) AS order_date,
    payments.payment_method,
    CAST(COUNT(DISTINCT orders.id) AS INTEGER) AS order_count,
    CAST(ROUND(SUM(payments.amount_cents) / 100.0, 2) AS DECIMAL(18, 2)) AS amount
FROM {{ ref('orders') }} AS orders
INNER JOIN {{ ref('payments') }} AS payments
    ON orders.id = payments.order_id
LEFT JOIN {{ ref('int_customers_current') }} AS customers
    ON orders.user_id = customers.id
WHERE
    NOT orders.is_deleted
    AND NOT payments.is_deleted
    AND payments.status = 'success'
    AND orders.status <> 'returned'
    AND COALESCE(customers.is_test, FALSE) = FALSE
GROUP BY 1, 2
