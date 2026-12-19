-- The customer history mart must never expose raw PII. Fails if any masked
-- column still equals its raw counterpart or if the mask format is missing.

SELECT
    history.customer_version_id,
    history.customer_id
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
