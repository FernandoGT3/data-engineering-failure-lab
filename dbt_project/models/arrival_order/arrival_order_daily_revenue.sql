{{ config(materialized='table', alias='daily_revenue') }}

{{ daily_revenue(ref('arrival_order_orders')) }}
