{{ config(materialized='view', alias='order_events') }}

select {{ order_event_columns() }}
from {{ ref('resilient_event_versions') }} as versions
where not exists (
    select 1
    from {{ ref('resilient_quarantined_events') }} as quarantined
    where quarantined.event_id = versions.event_id
)
