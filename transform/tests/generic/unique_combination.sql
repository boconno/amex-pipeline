-- One failing row per duplicated key; selects only a count, never the key values.
{% test unique_combination(model, columns) %}
select count(*) as duplicates
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
