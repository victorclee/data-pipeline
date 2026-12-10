{#
  Data-quality rules, defined once. stg_trips adds one boolean column per rule and dq_summary
  counts each. A NULL in a rule's column counts as flagged. invalidates: false = reported in
  dq_summary but the trip stays is_valid. Rules may use stg_trips' has_twin (the row is half of
  a reversal pair). The rule table in docs/plan.md describes each one.
#}
{% macro dq_rules() %}
  {{ return([
    {"name": "reversal", "invalidates": true, "sql": "fare_amount < 0 and has_twin"},
    {"name": "negative_fare", "invalidates": false, "sql": "fare_amount < 0 and not has_twin"},
    {"name": "zero_distance", "invalidates": true, "sql": "trip_distance <= 0"},
    {"name": "dropoff_before_pickup", "invalidates": true, "sql": "dropoff_at < pickup_at"},
    {"name": "outside_file_month", "invalidates": true,
     "sql": "strftime(pickup_at, '%Y-%m') <> month"},
    {"name": "over_10h", "invalidates": true, "sql": "dropoff_at > pickup_at + interval 10 hour"},
    {"name": "no_passengers", "invalidates": false, "sql": "coalesce(passenger_count, 0) = 0"},
  ]) }}
{% endmacro %}
