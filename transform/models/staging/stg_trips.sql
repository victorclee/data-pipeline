-- One row per trip from every TLC feed (var tlc_feeds), conformed to shared columns, with one
-- boolean per DQ rule (macros/dq_rules.sql) and is_valid. Flag, don't drop: marts filter.
with unioned as (
    {% for feed in var('tlc_feeds') %}
    select
        '{{ feed }}' as feed,
        vendor_id,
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
        month
    from {{ source('raw', feed ~ '_trips') }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select
    *,
    payment_type = 1 as is_card,  -- TLC: tips are only recorded for card payments
    date_diff('second', pickup_at, dropoff_at) / 60.0 as duration_min,
    {% for rule in dq_rules() %}
    coalesce({{ rule.sql }}, true) as {{ rule.name }},
    {% endfor %}
    not (
        {% for rule in dq_rules() if rule.invalidates %}
        {{ 'or ' if not loop.first }}coalesce({{ rule.sql }}, true)
        {% endfor %}
    ) as is_valid
from unioned
