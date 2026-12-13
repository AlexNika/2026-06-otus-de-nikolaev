{{ config(tags=['mart']) }}

-- Валидирует тест cumulative_orders = order_number в fct_user_order_history:
-- нумерация заказов пользователя плотная, без разрывов, начинается с 1.
select user_id
from {{ ref('fct_orders') }}
group by user_id
having max(order_number) <> count(*)
    or min(order_number) <> 1
