-- EXPERIMENTAL CONTROL: deliberately vulnerable to late events.
{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='merge', alias='orders') }}

-- The usual upsert: deduplicate within the delivery, then overwrite the target. The sequence is
-- compared between incoming events, but never with the row that is about to be overwritten.
select
    order_id,
    {{ order_status('event_type') }} as status,
    sequence as last_sequence,
    event_id as last_event_id,
    order_date,
    amount_cents,
    false as has_conflict
from {{ source('bronze', 'order_events') }}
where delivery_seq = {{ var('delivery_seq') }}
qualify row_number() over (partition by order_id order by sequence desc) = 1
