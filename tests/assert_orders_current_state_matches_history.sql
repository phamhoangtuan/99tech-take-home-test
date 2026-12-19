-- Incremental orders must equal latest-by-lsn state from full event history.
{{ assert_current_state_matches_history(
    'stg_cdc_orders',
    'orders',
    ['user_id', 'status', 'created_at', 'updated_at']
) }}
