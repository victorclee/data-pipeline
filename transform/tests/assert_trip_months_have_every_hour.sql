-- Every NYC local hour of every loaded trip month has a mart row. Fails (one row per missing
-- hour) e.g. when M+1 weather is not published yet: M's last local hours live in M+1's UTC
-- file. Expected hours come from the UTC range, so DST is right: 743 in March, 720 in November
-- (fall-back hour merged in staging).
with bounds as (
    select
        month,
        timezone('America/New_York', strptime(month || '-01', '%Y-%m-%d')) as starts_at,
        timezone('America/New_York', strptime(month || '-01', '%Y-%m-%d') + interval 1 month)
            as ends_at
    from (select distinct month from {{ ref('stg_yellow_trips') }})
),

expected as (
    select distinct b.month, date_trunc('hour', timezone('America/New_York', g.t)) as hour_local
    from bounds as b, generate_series(b.starts_at, b.ends_at - interval 1 hour, interval 1 hour) as g(t)
)

select e.month, e.hour_local
from expected as e
anti join {{ ref('rides_weather_hourly') }} as r using (hour_local)
