{{
    config(
        materialized='incremental',
        unique_key='id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
    )
}}

-- Current state of every payment seen in the CDC stream: one row per payments.id.
-- Same incremental pattern as orders: latest state is the event with the
-- highest lsn per id; affected ids are merged with their existing row so
-- late-arriving events cannot overwrite newer state. `gateway` is present from
-- the first build (NULL for batch 1 rows) because the source added it in
-- batch 2; on_schema_change = 'append_new_columns' guards future columns.

with new_events as (

    select
        event_id,
        op,
        lsn,
        source_ts,
        id,
        order_id,
        payment_method,
        amount_cents,
        status,
        gateway,
        created_at,
        updated_at,
        _loaded_at
    from {{ ref('stg_cdc_payments') }}
    {% if is_incremental() %}
    where _loaded_at > (
        select coalesce(max(last_loaded_at), cast('1970-01-01 00:00:00+00' as timestamptz))
        from {{ this }}
    )
    {% endif %}

),

candidates as (

    select * from new_events

    {% if is_incremental() %}
    union all
    select
        last_event_id as event_id,
        last_op as op,
        last_lsn as lsn,
        last_source_ts as source_ts,
        id,
        order_id,
        payment_method,
        amount_cents,
        status,
        gateway,
        created_at,
        updated_at,
        last_loaded_at as _loaded_at
    from {{ this }}
    where id in (select id from new_events)
    {% endif %}

),

latest_state as (

    select
        id,
        arg_max(order_id, lsn) filter (where op <> 'd') as order_id,
        arg_max(payment_method, lsn) filter (where op <> 'd') as payment_method,
        arg_max(amount_cents, lsn) filter (where op <> 'd') as amount_cents,
        arg_max(status, lsn) filter (where op <> 'd') as status,
        arg_max(gateway, lsn) filter (where op <> 'd') as gateway,
        arg_max(created_at, lsn) filter (where op <> 'd') as created_at,
        arg_max(updated_at, lsn) filter (where op <> 'd') as updated_at,
        arg_max(event_id, lsn) as last_event_id,
        arg_max(op, lsn) as last_op,
        max(lsn) as last_lsn,
        arg_max(source_ts, lsn) as last_source_ts,
        max(_loaded_at) as last_loaded_at
    from candidates
    group by id

)

select
    id,
    order_id,
    payment_method,
    amount_cents,
    status,
    gateway,
    created_at,
    updated_at,
    last_op = 'd' as is_deleted,
    last_event_id,
    last_op,
    last_lsn,
    last_source_ts,
    last_loaded_at
from latest_state
