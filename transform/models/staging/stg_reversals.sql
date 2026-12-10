-- A reversal pair: a fare, then the same trip (feed, month, vendor, times, zones) with the
-- fare negated, e.g. a disputed charge refunded. One key per pair, with the positive fare.
-- A table, so stg_trips (a view read by every mart and test) joins ~1M keys instead of
-- self-joining every trip on each read.
{{ config(materialized='table') }}

select distinct
    n.feed, n.month, n.vendor_id, n.pickup_at, n.dropoff_at, n.pu_location_id,
    n.do_location_id, -n.fare_amount as fare_amount
from {{ ref('stg_trips_unioned') }} as n
semi join {{ ref('stg_trips_unioned') }} as p
    on p.feed = n.feed
    and p.month = n.month
    and p.vendor_id = n.vendor_id
    and p.pickup_at = n.pickup_at
    and p.dropoff_at = n.dropoff_at
    and p.pu_location_id = n.pu_location_id
    and p.do_location_id = n.do_location_id
    and p.fare_amount = -n.fare_amount
where n.fare_amount < 0
