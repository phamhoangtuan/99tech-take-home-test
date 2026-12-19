-- Incremental payments must equal latest-by-lsn state from full event history.
{{ assert_current_state_matches_history(
    'stg_cdc_payments',
    'payments',
    ['order_id', 'payment_method', 'amount_cents', 'status', 'gateway',
     'created_at', 'updated_at']
) }}
