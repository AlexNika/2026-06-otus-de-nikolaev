select
    user_sk,
    user_id,
    total_orders,
    total_distinct_products,
    total_order_items
from {{ ref('dim_users') }}
where total_orders < 0
   or total_distinct_products < 0
   or total_order_items < 0