-- One row per trip from every TLC feed (stg_trips_unioned), with one
-- boolean per DQ rule (macros/dq_rules.sql), is_valid (a ride) and is_fare_valid (its fare
-- can be averaged). Flag, don't drop: marts filter.
with paired as (
    select u.*, r.feed is not null as has_twin
    from {{ ref('stg_trips_unioned') }} as u
    left join {{ ref('stg_reversals') }} as r
        on r.feed = u.feed
        and r.month = u.month
        and r.vendor_id = u.vendor_id
        and r.pickup_at = u.pickup_at
        and r.dropoff_at = u.dropoff_at
        and r.pu_location_id = u.pu_location_id
        and r.do_location_id = u.do_location_id
        and r.fare_amount = abs(u.fare_amount)
)

select
    * exclude (has_twin),
    payment_type = 1 as is_card,  -- TLC: tips are only recorded for card payments
    date_diff('second', pickup_at, dropoff_at) / 60.0 as duration_min,
    {% for rule in dq_rules() %}
    coalesce({{ rule.sql }}, true) as {{ rule.name }},
    {% endfor %}
    not (
        {% for rule in dq_rules() if rule.invalidates %}
        {{ 'or ' if not loop.first }}coalesce({{ rule.sql }}, true)
        {% endfor %}
    ) as is_valid,
    coalesce(fare_amount >= 0 and not has_twin, false) as is_fare_valid  -- refunded: no fare
from paired
