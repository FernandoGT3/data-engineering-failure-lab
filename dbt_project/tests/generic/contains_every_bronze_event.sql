{# Layer reconciliation: no event loaded into Bronze so far may be absent from the model. #}
{% test contains_every_bronze_event(model) %}
select event_id
from {{ source('bronze', 'order_events') }}
where delivery_seq <= {{ var('delivery_seq') }}
except
select event_id
from {{ model }}
{% endtest %}
