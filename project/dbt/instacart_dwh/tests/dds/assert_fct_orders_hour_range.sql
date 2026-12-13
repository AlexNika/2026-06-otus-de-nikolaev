select
    order_id,
    order_hour_of_day
from {{ ref('fct_orders') }}
where order_hour_of_day not between 0 and 23