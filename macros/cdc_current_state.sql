{#
    Incremental current-state query for deduplicated CDC events.

    One row per id; winner = highest lsn (not last ingested), so late events
    cannot overwrite newer state. Deletes keep last known business values and
    set is_deleted. Incremental runs add the existing row per affected id to
    the lsn comparison; last_loaded_at (max load timestamp seen for the id)
    is the watermark.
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
