{#
    PII masking and keyed hashing helpers for customer name, email, phone.

    Raw values stay in restricted layers (raw, staging, intermediate and
    snapshots.customers_snapshot). Marts expose masked values and SHA-256
    hashes keyed with PII_HASH_SALT (set a secret in production).
#}

{% macro mask_name(column) -%}
    CASE
        WHEN NULLIF(TRIM({{ column }}), '') IS NULL THEN NULL
        ELSE LEFT(TRIM({{ column }}), 1) || '***'
    END
{%- endmacro %}

{% macro mask_email(column) -%}
    CASE
        WHEN NULLIF(TRIM({{ column }}), '') IS NULL THEN NULL
        WHEN POSITION('@' IN TRIM({{ column }})) > 1
            THEN LEFT(TRIM({{ column }}), 1) || '***@'
                || SPLIT_PART(TRIM({{ column }}), '@', 2)
        ELSE LEFT(TRIM({{ column }}), 1) || '***'
    END
{%- endmacro %}

{% macro mask_phone(column) -%}
    CASE
        WHEN NULLIF(TRIM({{ column }}), '') IS NULL THEN NULL
        WHEN LENGTH(TRIM({{ column }})) >= 6
            THEN LEFT(TRIM({{ column }}), 3) || '****'
                || RIGHT(TRIM({{ column }}), 3)
        ELSE '***'
    END
{%- endmacro %}

{% macro hash_pii(column) -%}
    CASE
        WHEN {{ column }} IS NULL THEN NULL
        ELSE LOWER(SHA256(
            '{{ env_var("PII_HASH_SALT", "local-dev-only-salt") }}' || '|'
            || LOWER(TRIM(CAST({{ column }} AS VARCHAR)))
        ))
    END
{%- endmacro %}
