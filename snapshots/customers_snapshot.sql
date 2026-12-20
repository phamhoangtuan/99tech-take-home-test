{% snapshot customers_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='id',
        strategy='timestamp',
        updated_at='updated_at',
        hard_deletes='invalidate',
        tags=['pii'],
        meta={'pii': true},
    )
}}

-- SCD2 history of customer details. Each daily export replaces the previous
-- one in the source, so the snapshot is what preserves change history:
-- a new version is recorded when a customer's updated_at is newer than the
-- current version's dbt_valid_from, closing the previous version by setting
-- dbt_valid_to to that updated_at. Customers missing from an export are
-- invalidated (their current version is closed by setting dbt_valid_to).

SELECT * FROM {{ ref('int_customers_current') }}  -- noqa: LT02, AM04

{% endsnapshot %}
