-- Gold: collected events for each minute
select
    date_trunc('minute', event_time_utc) as event_minute,
    count(*) as total_events,
    count(*) filter (where is_bot) as bot_events
from {{ ref('silver_wiki_events') }}
group by 1
