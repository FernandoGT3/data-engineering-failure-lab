{{ config(materialized='incremental', incremental_strategy='append', alias='event_versions') }}

select distinct {{ order_event_columns() }}
from {{ source('bronze', 'order_events') }}
where delivery_seq = {{ var('delivery_seq') }}

{% if is_incremental() %}
-- Set difference over the full content: an identical event is already known and is skipped, while
-- the same event_id with different content is new information and is kept.
except
select {{ order_event_columns() }}
from {{ this }}
{% endif %}
