-- Finance's reference revenue, typed for reconciliation tests.

select
    cast(order_date as date) as order_date,
    cast(trim(payment_method) as varchar) as payment_method,
    cast(order_count as integer) as order_count,
    cast(amount as decimal(18, 2)) as amount
from {{ source('raw', 'finance_daily_revenue') }}
