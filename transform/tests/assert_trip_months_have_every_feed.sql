-- Warn when a loaded trip month lacks a feed (e.g. green failed to load): citywide totals in
-- the marts would silently cover fewer trips. Warn, not error: the failed load already exits 1.
{{ config(severity='warn') }}

select month, count(distinct feed) as feeds
from {{ ref('stg_trips') }}
group by month
having count(distinct feed) < {{ var('tlc_feeds') | length }}
