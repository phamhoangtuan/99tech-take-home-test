-- Data-quality assertions for customers_snapshot and masked customer_history.
-- Returns (check_name, record_key) for each violation.

WITH checks AS (
    SELECT
        'history_not_one_current_version' AS check_name,
        CAST(id AS VARCHAR) AS record_key
    FROM {{ ref('customers_snapshot') }}
    GROUP BY id
    HAVING COUNT(*) FILTER (WHERE dbt_valid_to IS NULL) <> 1
    UNION ALL
    SELECT
        'history_overlapping_versions' AS check_name,
        a.dbt_scd_id || ' / ' || b.dbt_scd_id AS record_key
    FROM {{ ref('customers_snapshot') }} AS a
    INNER JOIN {{ ref('customers_snapshot') }} AS b
        ON
            a.id = b.id
            AND a.dbt_scd_id < b.dbt_scd_id
            AND a.dbt_valid_from < COALESCE(
                b.dbt_valid_to, TIMESTAMP '9999-12-31 23:59:59'
            )
            AND b.dbt_valid_from < COALESCE(
                a.dbt_valid_to, TIMESTAMP '9999-12-31 23:59:59'
            )
    UNION ALL
    SELECT
        'history_current_mismatch' AS check_name,
        CAST(current_customers.id AS VARCHAR) AS record_key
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
    UNION ALL
    SELECT
        'pii_not_masked' AS check_name,
        history.customer_version_id AS record_key
    FROM {{ ref('customer_history') }} AS history
    INNER JOIN {{ ref('customers_snapshot') }} AS raw_customers
        ON history.customer_version_id = raw_customers.dbt_scd_id
    WHERE
        history.first_name_masked = raw_customers.first_name
        OR history.last_name_masked = raw_customers.last_name
        OR history.email_masked = raw_customers.email
        OR history.phone_masked = raw_customers.phone
        OR history.email_masked NOT LIKE '%***@%'
        OR history.phone_masked NOT LIKE '%****%'
        OR history.first_name_masked NOT LIKE '%***'
        OR history.last_name_masked NOT LIKE '%***'
)

SELECT * FROM checks
