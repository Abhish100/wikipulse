-- Gold: activity summary for each wiki
select
    wiki,
    count(*) as total_events,
    count(*) filter (where is_bot) as bot_events,
    count(*) filter (where not is_bot) as non_bot_events,
    round(100.0 * count(*) filter (where is_bot) / count(*), 1) as bot_percent,
    count(distinct user_name) as unique_users
from {{ ref('silver_wiki_events') }}
group by wiki
