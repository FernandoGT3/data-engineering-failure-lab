{{ config(materialized='table', alias='daily_revenue') }}

{{ daily_revenue(ref('baseline_orders')) }}
