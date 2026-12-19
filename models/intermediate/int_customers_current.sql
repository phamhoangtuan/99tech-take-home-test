-- Current customer records: one row per customer present in the most recently
-- landed daily export. A full export replaces the previous one, so customers
-- missing from the latest export are excluded here (and invalidated by the
-- customers_snapshot). Feeds the snapshot, which adds validity history.

with latest_export as (

    select _batch
    from {{ ref('stg_customers') }}
    group by _batch
    order by max(_loaded_at) desc
    limit 1

)

select
    customers.id,
    customers.first_name,
    customers.last_name,
    customers.email,
    customers.phone,
    customers.created_at,
    customers.updated_at,
    customers.is_test,
    customers._batch,
    customers._loaded_at
from {{ ref('stg_customers') }} as customers
where customers._batch = (select latest_export._batch from latest_export)
