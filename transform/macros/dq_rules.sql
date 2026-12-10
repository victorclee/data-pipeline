{#
  Data-quality rules, defined once. stg_trips adds one boolean column per rule and dq_summary
  counts each, so code and docs cannot drift. A NULL in a rule's column counts as flagged.
  invalidates: false = reported in dq_summary but the trip stays is_valid (e.g. passenger_count
  is driver-entered, often missing, and unused by the marts).
#}
{% macro dq_rules() %}
  {{ return([
    {"name": "negative_fare", "invalidates": true,
     "sql": "fare_amount < 0", "description": "fare_amount below 0 (or missing)"},
    {"name": "zero_distance", "invalidates": true,
     "sql": "trip_distance <= 0", "description": "trip_distance 0 or below (or missing)"},
    {"name": "dropoff_before_pickup", "invalidates": true,
     "sql": "dropoff_at < pickup_at", "description": "dropoff earlier than pickup"},
    {"name": "outside_file_month", "invalidates": true,
     "sql": "strftime(pickup_at, '%Y-%m') <> month",
     "description": "pickup not in the month of the file it came from"},
    {"name": "over_10h", "invalidates": true,
     "sql": "dropoff_at > pickup_at + interval 10 hour", "description": "trip longer than 10 hours"},
    {"name": "no_passengers", "invalidates": false,
     "sql": "coalesce(passenger_count, 0) = 0",
     "description": "passenger_count 0 or missing (reported only)"},
  ]) }}
{% endmacro %}
