-- Every customer in the snapshot must have exactly one current version.

SELECT
    id,
    COUNT(*) FILTER (WHERE dbt_valid_to IS NULL) AS current_versions
FROM {{ ref('customers_snapshot') }}
GROUP BY id
HAVING COUNT(*) FILTER (WHERE dbt_valid_to IS NULL) <> 1
