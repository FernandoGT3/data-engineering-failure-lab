{# Business rule: the source numbers the events of an order 1, 2, 3... so a gap proves that an
   earlier event has not arrived. The opposite does not hold: a missing last event leaves no gap. #}
{% test has_contiguous_sequences(model) %}
select order_id
from {{ model }}
group by order_id
having max(sequence) != count(distinct sequence)
{% endtest %}
