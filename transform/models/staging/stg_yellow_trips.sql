-- One row per trip. No quality filtering yet (DQ flags arrive in slice 2).
select
    pickup_at,
    dropoff_at,
    pu_location_id,
    do_location_id,
    passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount,
    payment_type,
    payment_type = 1 as is_card,  -- TLC: tips are only recorded for card payments
    date_diff('second', pickup_at, dropoff_at) / 60.0 as duration_min,
    month
from {{ source('raw', 'yellow_trips') }}
