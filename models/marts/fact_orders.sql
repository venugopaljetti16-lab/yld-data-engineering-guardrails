{{
  config(
    materialized='incremental',
    unique_key='order_id',
    cluster_by=['order_date'],
    partition_by={
      'field': 'order_date',
      'data_type': 'date',
      'granularity': 'day'
    },
    tags=['marts', 'quality']
  )
}}

-- Mart layer: dimensional model optimized for analytics queries
-- Incremental strategy: only process new/updated orders
-- Partitioning: enables date-range query pruning
-- Clustering: optimizes joins on order_id

with orders as (
  select * from {{ ref('stg_orders') }}
  {% if is_incremental() %}
  -- Only process orders updated since last run
  where updated_at >= (select max(updated_at) from {{ this }})
  {% endif %}
),

enriched as (
  select
    order_id,
    customer_id,
    order_date,
    order_total,
    order_status,
    created_at,
    updated_at,
    -- Derived fields for analytics
    extract(year from order_date) as order_year,
    extract(month from order_date) as order_month,
    extract(dayofweek from order_date) as order_dayofweek,
    case
      when order_total < 50 then 'small'
      when order_total < 200 then 'medium'
      else 'large'
    end as order_size_category
  from orders
)

select * from enriched
