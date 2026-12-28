-- EXPERIMENTAL CONTROL: deliberately vulnerable to redelivery.
{{ config(materialized='incremental', incremental_strategy='append', alias='order_events') }}

select {{ order_event_columns() }}
from {{ source('bronze', 'order_events') }}
where delivery_seq = {{ var('delivery_seq') }}
