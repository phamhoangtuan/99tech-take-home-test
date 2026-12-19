with source as (

    select * from {{ source('raw', 'cdc_orders') }}

),

deduplicated as (

    -- The CDC feed can deliver the same event_id more than once (within a
    -- batch and across batches), always with the same payload. Keep one row
    -- per event_id, choosing deterministically by first load then offset.
    select
        *,
        row_number() over (
            partition by event_id
            order by _loaded_at, cast(kafka_offset as bigint)
        ) as _event_rownum
    from source

),

renamed as (

    select
        event_id,
        cast(kafka_offset as bigint) as kafka_offset,
        lower(trim(op)) as op,
        cast(lsn as bigint) as lsn,
        -- Timestamps are stored as UTC-naive TIMESTAMP so any downstream date
        -- extraction is UTC regardless of the session timezone.
        cast(cast(source_ts as timestamptz) at time zone 'UTC' as timestamp) as source_ts,
        cast(cast(ingested_at as timestamptz) at time zone 'UTC' as timestamp) as ingested_at,
        cast(id as bigint) as id,
        cast(nullif(trim(user_id), '') as bigint) as user_id,
        nullif(trim(status), '') as status,
        cast(cast(nullif(trim(created_at), '') as timestamptz) at time zone 'UTC' as timestamp) as created_at,
        cast(cast(nullif(trim(updated_at), '') as timestamptz) at time zone 'UTC' as timestamp) as updated_at,
        _batch,
        _loaded_at
    from deduplicated
    where _event_rownum = 1

)

select * from renamed
