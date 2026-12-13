-- marts/dim_users_current.sql
{{ config(
    materialized='view',
    alias='dim_users'
) }}

SELECT user_sk,
       user_id,
       first_order_date,
       last_order_date,
       total_orders,
       total_distinct_products,
       total_order_items
FROM {{ ref('dim_users') }}
WHERE current_flag = true