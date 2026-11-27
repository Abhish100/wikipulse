-- Silver: one clean row per event
with ranked as (
    select
        *,
        row_number() over (
            partition by event_id
            order by ingested_at, kafka_partition, kafka_offset
        ) as copy_number
    from {{ source('bronze', 'wiki_events') }}
)

select
    event_id,
    cast(cast(event_time as timestamptz) at time zone 'UTC' as timestamp) as event_time_utc,
    json_extract_string(raw_json, '$.meta.domain') as domain,
    wiki,
    event_type,
    title,
    user_name,
    coalesce(is_bot, false) as is_bot
from ranked
where copy_number = 1
