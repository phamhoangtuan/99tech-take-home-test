{#
    PII masking helpers for customer name, email and phone.

    Raw values stay in the restricted layers (raw, staging, intermediate and
    snapshots.customers_snapshot).Mart models expose only masked values.
#}

{% macro mask_name(column) -%}
    CASE
        WHEN {{ column }} IS NULL THEN NULL
        ELSE LEFT({{ column }}, 1) || '***'
    END
{%- endmacro %}

{% macro mask_email(column) -%}
    CASE
        WHEN {{ column }} IS NULL THEN NULL
        ELSE LEFT({{ column }}, 1) || '***@' || SPLIT_PART({{ column }}, '@', 2)
    END
{%- endmacro %}

{% macro mask_phone(column) -%}
    CASE
        WHEN {{ column }} IS NULL THEN NULL
        ELSE LEFT({{ column }}, 3) || '****' || RIGHT({{ column }}, 3)
    END
{%- endmacro %}
