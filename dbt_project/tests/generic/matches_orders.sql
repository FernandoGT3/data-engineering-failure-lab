{# Layer reconciliation: Gold totals must equal the totals of the orders they summarize. #}
{% test matches_orders(model, orders) %}
with gold as (
    select
        coalesce(sum(orders_count), 0) as orders_count,
        coalesce(sum(revenue_cents), 0) as revenue_cents
    from {{ model }}
),

silver as (
    select
        count(*) as orders_count,
        coalesce(sum(amount_cents) filter (where status = 'paid'), 0) as revenue_cents
    from {{ orders }}
    where order_date is not null
)

select *
from gold
cross join silver
where gold.orders_count != silver.orders_count or gold.revenue_cents != silver.revenue_cents
{% endtest %}
