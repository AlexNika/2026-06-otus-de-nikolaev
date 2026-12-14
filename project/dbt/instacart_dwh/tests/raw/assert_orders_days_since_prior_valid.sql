-- Бизнес-правило датасета (TODO 2.3): days_since_prior_order строго NULL
-- для первого заказа пользователя (order_number = 1) и NOT NULL в диапазоне
-- 0..30 для последующих (Instacart ограничивает интервал 30 днями).
-- Битый order_number (NULL или < 1) — тоже нарушение: в raw.orders для
-- order_number нет not_null/range-тестов, проверка начинается здесь.
-- Проверяется на raw-слое до трансформаций: тест подхватывается селектором
-- source:* DAG-а instacart_transform_v2 (родитель — source raw.orders).
select
    order_id,
    user_id,
    order_number,
    days_since_prior_order
from {{ source('raw', 'orders') }}
where order_number is null
   or order_number < 1
   or (order_number = 1 and days_since_prior_order is not null)
   or (order_number > 1 and (
            days_since_prior_order is null
            or days_since_prior_order not between 0 and 30
       ))