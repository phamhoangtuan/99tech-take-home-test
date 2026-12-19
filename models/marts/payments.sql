{{
    config(
        materialized='incremental',
        unique_key='id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
    )
}}

-- Current state of every payment seen in the CDC stream: one row per
-- payments.id. `gateway` is present from the first build (NULL for batch 1
-- rows) because the source added it in batch 2.
{{ cdc_current_state(
    source_relation=ref('stg_cdc_payments'),
    business_columns=['order_id', 'payment_method', 'amount_cents', 'status', 'gateway', 'created_at', 'updated_at']
) }}
