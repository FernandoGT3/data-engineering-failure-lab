-- The variables are only set by F06, which deploys a wrong update key on purpose.
{{ config(
    materialized='incremental',
    unique_key=var('orders_update_key', 'order_id'),
    incremental_strategy=var('orders_update_strategy', 'merge'),
    alias='orders'
) }}

-- Recompute every order touched by this delivery from its full history, instead of applying the
-- delivery as a delta. Repeating the computation yields the same rows, so a replay is harmless.
-- With --full-refresh, every order is recomputed, which repairs a table that cannot be trusted.
with affected as (
    -- Goes through all versions of the delivered events, because a conflicting version may name a
    -- different order than the one received before.
    select distinct order_id
    from {{ ref('resilient_event_versions') }}
    {% if is_incremental() %}
    where event_id in (
        select event_id
        from {{ source('bronze', 'order_events') }}
        where delivery_seq = {{ var('delivery_seq') }}
    )
    {% endif %}
),

latest as (
    select *
    from {{ ref('resilient_order_events') }}
    where order_id in (select order_id from affected)
    -- No ties: events that share a sequence are quarantined.
    qualify row_number() over (partition by order_id order by sequence desc) = 1
)

select
    affected.order_id,
    {{ order_status('latest.event_type') }} as status,
    latest.sequence as last_sequence,
    latest.event_id as last_event_id,
    latest.order_date,
    latest.amount_cents,
    affected.order_id in (
        select order_id from {{ ref('resilient_quarantined_events') }}
    ) as has_conflict
from affected
-- An order whose every event is quarantined keeps a row, with an unknown state.
left join latest using (order_id)
