-- Customer details with change history (SCD2), safe for downstream use.
-- One row per customer version; is_current marks the latest version.
--
-- PII handling: first_name, last_name, email and phone are masked here via
-- the macros in macros/mask_pii.sql. Raw PII values are only present in the
-- restricted upstream layers (raw -> staging -> intermediate -> snapshot).

SELECT
    dbt_scd_id AS customer_version_id,
    id AS customer_id,
    {{ mask_name('first_name') }} AS first_name_masked,
    {{ mask_name('last_name') }} AS last_name_masked,
    {{ mask_email('email') }} AS email_masked,
    {{ mask_phone('phone') }} AS phone_masked,
    is_test,
    created_at,
    updated_at,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    dbt_valid_to IS NULL AS is_current
FROM {{ ref('customers_snapshot') }}
