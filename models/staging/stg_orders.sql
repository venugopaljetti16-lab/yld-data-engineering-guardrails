{{
  config(
    materialized='view',
    tags=['staging', 'schema']
  )
}}

-- Staging layer: type casting, basic validation, no business logic
-- Materialized as view to minimize cost and ensure freshness

with source as (
  select
    order_id,
    customer_id,
    order_date,
    order_total,
    order_status,
    created_at,
    updated_at
  from {{ source('raw', 'orders') }}
)

select
  cast(order_id as string) as order_id,
  cast(customer_id as string) as customer_id,
  cast(order_date as date) as order_date,
  cast(order_total as numeric) as order_total,
  cast(order_status as string) as order_status,
  cast(created_at as timestamp) as created_at,
  cast(updated_at as timestamp) as updated_at
from source
