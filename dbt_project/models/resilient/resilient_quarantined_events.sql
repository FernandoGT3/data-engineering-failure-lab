{{ config(materialized='view', alias='quarantined_events') }}

with counted as (
    select
        {{ order_event_columns() }},
        count(*) over (partition by event_id) as contents_for_event,
        count(*) over (partition by order_id, sequence) as claims_on_sequence
    from {{ ref('resilient_event_versions') }}
)

select
    {{ order_event_columns() }},
    case
        when contents_for_event > 1 then 'event_id_reused_with_different_content'
        else 'order_sequence_claimed_by_several_events'
    end as reason
from counted
where contents_for_event > 1 or claims_on_sequence > 1
