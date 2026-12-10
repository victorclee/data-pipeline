-- Citywide rides (valid trips, every TLC feed) vs weather, one row per local hour that has
-- weather, limited to months whose trips are loaded. Weather is the spine (hours with no rides show 0), but weather
-- lands ~2 months before TLC and the UTC month file spills into the previous local month,
-- so without the month filter those hours would show a false 0 rides.
with trip_months as (
    select distinct month from {{ ref('stg_trips') }}  -- all rows: a month is loaded either way
),

trips as (
    select
        date_trunc('hour', pickup_at) as hour_local,
        count(*) as rides,
        avg(fare_amount) filter (where is_fare_valid) as avg_fare,
        sum(tip_amount) filter (where is_card and is_fare_valid)
            / nullif(sum(fare_amount) filter (where is_card and is_fare_valid), 0) as tip_pct_card,
        avg(duration_min) as avg_duration_min,
        sum(trip_distance) filter (where duration_min > 0)
            / nullif(sum(duration_min) filter (where duration_min > 0) / 60.0, 0) as avg_speed_mph
    from {{ ref('stg_trips') }}
    where is_valid
    group by 1
)

select
    w.hour_local,
    coalesce(t.rides, 0) as rides,
    t.avg_fare,
    t.tip_pct_card,
    t.avg_duration_min,
    t.avg_speed_mph,
    w.temperature_c,
    w.precipitation_mm,
    w.rain_mm,
    w.snowfall_cm,
    w.wind_kmh,
    w.weather_code
from {{ ref('stg_weather_hourly') }} as w
inner join trip_months as m on strftime(w.hour_local, '%Y-%m') = m.month
left join trips as t using (hour_local)
