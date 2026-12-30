-- Fails for every combination of the given columns that appears more than once.
-- (dbt_utils has a similar test, but dbt packages download from GitHub, and this project installs nothing from there.)
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as copies
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
