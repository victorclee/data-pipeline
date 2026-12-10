-- Every TLC feed (var tlc_feeds) unioned on the shared canonical columns. Ephemeral: inlined
-- into stg_trips and stg_reversals.
{{ config(materialized='ephemeral') }}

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
