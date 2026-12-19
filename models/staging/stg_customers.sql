-- One row per customer per daily export batch. This model intentionally keeps
-- PII columns; masking for downstream consumers is handled in the marts.

SELECT
    CAST(id AS BIGINT) AS id,
    NULLIF(TRIM(first_name), '') AS first_name,
    NULLIF(TRIM(last_name), '') AS last_name,
    NULLIF(TRIM(email), '') AS email,
    NULLIF(TRIM(phone), '') AS phone,
    {{ utc_timestamp('created_at') }} AS created_at,
    {{ utc_timestamp('updated_at') }} AS updated_at,
    CAST(is_test AS BOOLEAN) AS is_test,
    _batch,
    _loaded_at
FROM {{ source('raw', 'customer_exports') }}
