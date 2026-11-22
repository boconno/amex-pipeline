{% test non_negative(model, column_name) %}
select 1 as negative_value from {{ model }} where {{ column_name }} < 0
{% endtest %}
