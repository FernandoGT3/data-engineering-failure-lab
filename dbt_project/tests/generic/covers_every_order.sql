{# Reconciliation of a table that is updated in place: every order that has an event must have a row.
   A test of the table alone cannot see an order that is not there. #}
{% test covers_every_order(model, events) %}
select distinct order_id
from {{ events }}
except
select order_id
from {{ model }}
{% endtest %}
