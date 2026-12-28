{# Business rule: an order must reflect its event with the highest sequence. #}
{% test holds_latest_sequence(model, events) %}
select orders.order_id
from {{ model }} as orders
inner join {{ events }} as events using (order_id)
group by orders.order_id, orders.last_sequence
having max(events.sequence) != orders.last_sequence
{% endtest %}
