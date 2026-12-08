-- One row per NYC local hour. Raw is UTC; TLC timestamps are naive local, so we join on local.
-- DST fall-back maps two UTC hours onto the same local hour: average levels, sum amounts,
-- keep the worst weather code. Spring-forward's missing local hour simply has no row.
with localized as (
    select
        (observed_at_utc at time zone 'UTC') at time zone 'America/New_York' as observed_at_local,
        *
    from {{ source('raw', 'weather_hourly') }}
)

select
    date_trunc('hour', observed_at_local) as hour_local,
    avg(temperature_2m) as temperature_c,
    sum(precipitation) as precipitation_mm,
    sum(rain) as rain_mm,
    sum(snowfall) as snowfall_cm,
    avg(wind_speed_10m) as wind_kmh,
    max(weather_code) as weather_code,
    count(*) as utc_hours
from localized
group by 1
