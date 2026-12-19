{#
    Singular-test helper: compares an incremental current-state model with
    the latest state recomputed from the full deduplicated event history.
    Returns one row per mismatch; no rows means the test passes.
#}
{% macro assert_current_state_matches_history(source_model, model, business_columns) %}

WITH expected AS (

    SELECT
        id,
{% for column in business_columns %}
        ARG_MAX({{ column }}, lsn) FILTER (WHERE op <> 'd') AS {{ column }},
{% endfor %}
        ARG_MAX(event_id, lsn) AS last_event_id,
        ARG_MAX(op, lsn) AS last_op,
        MAX(lsn) AS last_lsn,
        ARG_MAX(source_ts, lsn) AS last_source_ts
    FROM {{ ref(source_model) }}
    GROUP BY id

)

SELECT COALESCE(expected.id, actual.id) AS id
FROM expected
FULL OUTER JOIN {{ ref(model) }} AS actual
    ON expected.id = actual.id
WHERE expected.id IS NULL
    OR actual.id IS NULL
{% for column in business_columns %}
    OR actual.{{ column }} IS DISTINCT FROM expected.{{ column }}
{% endfor %}
    OR actual.is_deleted IS DISTINCT FROM (expected.last_op = 'd')
    OR actual.last_event_id IS DISTINCT FROM expected.last_event_id
    OR actual.last_op IS DISTINCT FROM expected.last_op
    OR actual.last_lsn IS DISTINCT FROM expected.last_lsn
    OR actual.last_source_ts IS DISTINCT FROM expected.last_source_ts

{% endmacro %}
