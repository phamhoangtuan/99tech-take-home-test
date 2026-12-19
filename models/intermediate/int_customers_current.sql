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
    id,
    first_name,
    last_name,
    email,
    phone,
    created_at,
    updated_at,
    is_test,
    _batch,
    _loaded_at
from {{ ref('stg_customers') }}
where _batch = (select _batch from latest_export)
