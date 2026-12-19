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

WITH new_events AS (

    SELECT
        event_id,
        op,
        lsn,
        source_ts,
        id,
{% for column in business_columns %}
        {{ column }},
{% endfor %}
        _loaded_at
    FROM {{ source_relation }}
    {% if is_incremental() %}
    WHERE _loaded_at > (
        SELECT COALESCE(MAX(last_loaded_at), CAST('1970-01-01 00:00:00+00' AS TIMESTAMPTZ))
        FROM {{ this }}
    )
    {% endif %}

),

candidates AS (

    SELECT * FROM new_events

    {% if is_incremental() %}
    UNION ALL

    SELECT
        last_event_id AS event_id,
        last_op AS op,
        last_lsn AS lsn,
        last_source_ts AS source_ts,
        id,
{% for column in business_columns %}
        {{ column }},
{% endfor %}
        last_loaded_at AS _loaded_at
    FROM {{ this }}
    WHERE id IN (SELECT id FROM new_events)
    {% endif %}

),

latest_state AS (

    SELECT
        id,
{% for column in business_columns %}
        ARG_MAX({{ column }}, lsn) FILTER (WHERE op <> 'd') AS {{ column }},
{% endfor %}
        ARG_MAX(event_id, lsn) AS last_event_id,
        ARG_MAX(op, lsn) AS last_op,
        MAX(lsn) AS last_lsn,
        ARG_MAX(source_ts, lsn) AS last_source_ts,
        MAX(_loaded_at) AS last_loaded_at
    FROM candidates
    GROUP BY id

)

SELECT
    id,
{% for column in business_columns %}
    {{ column }},
{% endfor %}
    last_op = 'd' AS is_deleted,
    last_event_id,
    last_op,
    last_lsn,
    last_source_ts,
    last_loaded_at
FROM latest_state

{% endmacro %}
