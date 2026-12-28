-- EXPERIMENTAL CONTROL: deliberately vulnerable to redelivery.
{{ config(materialized='table', alias='orders') }}

with latest as (
    select order_id, max(sequence) as sequence
    from {{ ref('baseline_order_events') }}
    group by order_id
)

select
    events.order_id,
    {{ order_status('events.event_type') }} as status,
    events.sequence as last_sequence,
    events.event_id as last_event_id,
    events.order_date,
    events.amount_cents,
    false as has_conflict
from {{ ref('baseline_order_events') }} as events
-- Assumes (order_id, sequence) is unique. A replayed event breaks that and duplicates the order.
inner join latest using (order_id, sequence)
