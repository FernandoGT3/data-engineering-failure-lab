{# Gold is identical for both strategies, so any difference observed in it comes from Silver. #}
{% macro daily_revenue(orders) -%}
    select
        order_date,
        count(*) as orders_count,
        count(*) filter (where status = 'paid') as paid_orders,
        count(*) filter (where status = 'cancelled') as cancelled_orders,
        coalesce(sum(amount_cents) filter (where status = 'paid'), 0)::bigint as revenue_cents
    from {{ orders }}
    -- Orders whose every event is quarantined have no known date or value.
    where order_date is not null
    group by order_date
{%- endmacro %}
