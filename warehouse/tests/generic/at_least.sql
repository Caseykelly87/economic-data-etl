{% test at_least(model, column_name, minimum) %}
-- Fails with one row per value below the minimum. Used for keys whose
-- valid range is open-ended (department ids), so no list of ids is
-- written into the project.
select {{ column_name }}
from {{ model }}
where {{ column_name }} < {{ minimum }}
{% endtest %}
