-- Three orders reference customers that are not in the customer export
-- (user_id 900, 901, 902). Finance treats them as non-test and includes
-- them. Fail if any other order has a user_id without a customer record.

SELECT
    orders.id AS order_id,
    orders.user_id
FROM {{ ref('orders') }} AS orders
LEFT JOIN {{ ref('int_customers_current') }} AS customers
    ON orders.user_id = customers.id
WHERE
    orders.user_id IS NOT NULL
    AND customers.id IS NULL
    AND orders.user_id NOT IN (900, 901, 902)
