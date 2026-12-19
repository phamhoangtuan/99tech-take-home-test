-- Referential integrity: every payment must belong to an order in `orders`.
-- Payments and orders are separate CDC streams and can land in different
-- batches (e.g. orders 1589 and 1688 land in batch 2), so this check only
-- runs once orders from the whole 2018-04-10..16 reference period exist.

WITH period_loaded AS (

    SELECT MAX(CAST(created_at AS DATE)) >= DATE '2018-04-16' AS is_loaded
    FROM {{ ref('orders') }}

)

SELECT
    payments.id AS payment_id,
    payments.order_id
FROM {{ ref('payments') }} AS payments
LEFT JOIN {{ ref('orders') }} AS orders
    ON payments.order_id = orders.id
CROSS JOIN period_loaded
WHERE
    orders.id IS NULL
    AND period_loaded.is_loaded
