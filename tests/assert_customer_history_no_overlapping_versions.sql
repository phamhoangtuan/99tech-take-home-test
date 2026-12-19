-- A customer's validity periods must not overlap. Treats each version as a
-- half-open interval [dbt_valid_from, dbt_valid_to), with NULL valid_to as
-- the open end.

SELECT
    a.id AS customer_id,
    a.dbt_scd_id AS version_a,
    b.dbt_scd_id AS version_b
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
