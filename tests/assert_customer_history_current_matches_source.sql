-- The current version in the snapshot must match the latest customer export.

SELECT current_customers.id
FROM {{ ref('int_customers_current') }} AS current_customers
LEFT JOIN {{ ref('customers_snapshot') }} AS history
    ON
        current_customers.id = history.id
        AND history.dbt_valid_to IS NULL
WHERE
    history.id IS NULL
    OR history.first_name IS DISTINCT FROM current_customers.first_name
    OR history.last_name IS DISTINCT FROM current_customers.last_name
    OR history.email IS DISTINCT FROM current_customers.email
    OR history.phone IS DISTINCT FROM current_customers.phone
    OR history.is_test IS DISTINCT FROM current_customers.is_test
    OR history.updated_at IS DISTINCT FROM current_customers.updated_at
