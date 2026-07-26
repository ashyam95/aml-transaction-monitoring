{#
  Two generic tests the project needs, written here rather than pulling in
  dbt_utils for them. A generic test is just a query that returns the offending
  rows: zero rows means the assertion holds.
#}

{% test positive(model, column_name) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} is null or {{ column_name }} <= 0
{% endtest %}


{% test unique_combination(model, combination_of_columns) %}
{% set columns = combination_of_columns | join(", ") %}
select {{ columns }}
from {{ model }}
group by {{ columns }}
having count(*) > 1
{% endtest %}
