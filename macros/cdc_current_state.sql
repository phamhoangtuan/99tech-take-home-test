{#
    Reusable incremental "current state" query for CDC event models.

    Arguments
      source_relation  : relation with one row per CDC event (already
                         deduplicated) exposing event_id, op, lsn, source_ts,
                         id, _loaded_at and the business columns.
      business_columns : payload columns in output order.

    Behaviour
      * One output row per id. Latest state = highest lsn for that id, never
        last-ingested (events can arrive late with a lower lsn).
      * Deletes (op = 'd') keep the last known business values and get
        is_deleted = true.
      * Incremental runs read only events loaded after the last processed
        load timestamp, then combine them with the existing row for each
        affected id as one more event in the lsn comparison. This makes late
        arrivals safe and the merge idempotent.
      * last_loaded_at is the highest load timestamp seen for the id, even
        from events that lost the lsn comparison; it drives the watermark.
#}
{% macro cdc_current_state(source_relation, business_columns) %}

with new_events as (

    select
        event_id,
        op,
        lsn,
        source_ts,
        id,
{% for column in business_columns %}
        {{ column }},
{% endfor %}
        _loaded_at
    from {{ source_relation }}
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
{% for column in business_columns %}
        {{ column }},
{% endfor %}
        last_loaded_at as _loaded_at
    from {{ this }}
    where id in (select id from new_events)
    {% endif %}

),

latest_state as (

    select
        id,
{% for column in business_columns %}
        arg_max({{ column }}, lsn) filter (where op <> 'd') as {{ column }},
{% endfor %}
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
{% for column in business_columns %}
    {{ column }},
{% endfor %}
    last_op = 'd' as is_deleted,
    last_event_id,
    last_op,
    last_lsn,
    last_source_ts,
    last_loaded_at
from latest_state

{% endmacro %}
