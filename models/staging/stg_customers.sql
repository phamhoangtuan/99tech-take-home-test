-- One row per customer per daily export batch. This model intentionally keeps
-- PII columns; masking for downstream consumers is handled in the marts.

select
    cast(id as bigint) as id,
    nullif(trim(first_name), '') as first_name,
    nullif(trim(last_name), '') as last_name,
    nullif(trim(email), '') as email,
    nullif(trim(phone), '') as phone,
    cast(cast(created_at as timestamptz) at time zone 'UTC' as timestamp) as created_at,
    cast(cast(updated_at as timestamptz) at time zone 'UTC' as timestamp) as updated_at,
    cast(is_test as boolean) as is_test,
    _batch,
    _loaded_at
from {{ source('raw', 'customer_exports') }}
