{#
    Parse an ISO-8601 UTC timestamp string from the raw layer into a
    UTC-naive TIMESTAMP. The double cast treats the source offset correctly
    and removes the session timezone from the result, so any downstream
    date extraction (e.g. created_at::date) is always in UTC.
#}
{% macro utc_timestamp(column) -%}
    cast(cast(nullif(trim({{ column }}), '') as timestamptz) at time zone 'UTC' as timestamp)
{%- endmacro %}
