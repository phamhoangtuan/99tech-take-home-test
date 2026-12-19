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

select
    cast(orders.created_at as date) as order_date,
    payments.payment_method,
    cast(count(distinct orders.id) as integer) as order_count,
    cast(round(sum(payments.amount_cents) / 100.0, 2) as decimal(18, 2)) as amount
from {{ ref('orders') }} as orders
inner join {{ ref('payments') }} as payments
    on orders.id = payments.order_id
left join {{ ref('int_customers_current') }} as customers
    on orders.user_id = customers.id
where
    not orders.is_deleted
    and not payments.is_deleted
    and payments.status = 'success'
    and orders.status <> 'returned'
    and coalesce(customers.is_test, false) = false
group by 1, 2
