{{ config(materialized='table', alias='daily_revenue') }}

{{ daily_revenue(ref('resilient_orders')) }}
