select
    order_id,
    order_dow
from {{ ref('fct_orders') }}
where order_dow not between 0 and 6