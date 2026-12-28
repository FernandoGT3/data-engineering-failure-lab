{# The content of an event: two rows are the same event version only if all of these match. #}
{% macro order_event_columns() -%}
    event_id, order_id, event_type, sequence, occurred_at, order_date, amount_cents
{%- endmacro %}
