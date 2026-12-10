{# Fails (or warns, per severity) for every row where column_name is above max_value. #}
{% test at_most(model, column_name, max_value) %}
select * from {{ model }} where {{ column_name }} > {{ max_value }}
{% endtest %}
