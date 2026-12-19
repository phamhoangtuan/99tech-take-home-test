{{
    config(
        materialized='incremental',
        unique_key='id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
    )
}}

-- Current state of every order seen in the CDC stream: one row per orders.id.
--
-- * "Latest" means highest lsn for that id, not last ingested / highest offset:
--   events can arrive late with a lower lsn than the state we already hold.
-- * Deleted orders stay in this model with is_deleted = true and carry their
--   last known attributes; consumers (e.g. Finance revenue) filter them out.
-- * Incrementally, only events loaded after the last processed load timestamp
--   are read. They are merged with the existing row for each affected id and
--   the winner is chosen by lsn, so late-arriving events can never overwrite
--   newer state already in the table.

with new_events as (

    select
        event_id,
        op,
        lsn,
        source_ts,
        id,
        user_id,
        status,
        created_at,
        updated_at,
        _loaded_at
    from {{ ref('stg_cdc_orders') }}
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
    -- Existing current state for affected ids, represented as one more event
    -- at its last lsn, so the lsn comparison spans everything seen so far.
    select
        last_event_id as event_id,
        last_op as op,
        last_lsn as lsn,
        last_source_ts as source_ts,
        id,
        user_id,
        status,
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
        -- Business columns come from the latest non-delete event, so deleted
        -- orders keep their last known attributes.
        arg_max(user_id, lsn) filter (where op <> 'd') as user_id,
        arg_max(status, lsn) filter (where op <> 'd') as status,
        arg_max(created_at, lsn) filter (where op <> 'd') as created_at,
        arg_max(updated_at, lsn) filter (where op <> 'd') as updated_at,
        arg_max(event_id, lsn) as last_event_id,
        arg_max(op, lsn) as last_op,
        max(lsn) as last_lsn,
        arg_max(source_ts, lsn) as last_source_ts,
        -- Highest load timestamp seen for this id, including late events that
        -- lost the lsn comparison. Used as the incremental watermark.
        max(_loaded_at) as last_loaded_at
    from candidates
    group by id

)

select
    id,
    user_id,
    status,
    created_at,
    updated_at,
    last_op = 'd' as is_deleted,
    last_event_id,
    last_op,
    last_lsn,
    last_source_ts,
    last_loaded_at
from latest_state
