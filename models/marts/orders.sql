{{
    config(
        materialized='incremental',
        unique_key='id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
    )
}}

-- Current state of every order seen in the CDC stream: one row per orders.id.
-- See macros/cdc_current_state.sql for the incremental and delete-handling
-- logic shared with payments.
{{ cdc_current_state(
    source_relation=ref('stg_cdc_orders'),
    business_columns=['user_id', 'status', 'created_at', 'updated_at']
) }}
