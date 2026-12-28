{% macro order_status(event_type) -%}
    case {{ event_type }}
        when 'order_placed' then 'placed'
        when 'order_updated' then 'placed'
        when 'order_paid' then 'paid'
        when 'order_cancelled' then 'cancelled'
    end
{%- endmacro %}
