-- One row per (feed, month): trip count, invalid count and share, and one <rule>_rows count
-- per DQ rule (macros/dq_rules.sql). Threshold tests on invalid_pct live in _marts.yml.
select
    feed,
    month,
    count(*) as rows,
    count(*) filter (where not is_valid) as invalid_rows,
    count(*) filter (where not is_valid) / count(*) as invalid_pct,
    {% for rule in dq_rules() %}
    count(*) filter (where {{ rule.name }}) as {{ rule.name }}_rows{{ ',' if not loop.last }}
    {% endfor %}
from {{ ref('stg_trips') }}
group by feed, month
