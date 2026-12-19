-- Current customer records: one row per customer present in the most recently
-- landed daily export. A full export replaces the previous one, so customers
-- missing from the latest export are excluded here (and invalidated by the
-- customers_snapshot). Feeds the snapshot, which adds validity history.

WITH latest_export AS (

    SELECT _batch
    FROM {{ ref('stg_customers') }}
    GROUP BY _batch
    ORDER BY MAX(_loaded_at) DESC
    LIMIT 1

)

SELECT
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
FROM {{ ref('stg_customers') }} AS customers
WHERE customers._batch = (SELECT latest_export._batch FROM latest_export)
