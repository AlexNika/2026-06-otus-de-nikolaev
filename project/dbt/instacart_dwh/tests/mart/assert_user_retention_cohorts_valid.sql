{{ config(tags=['mart']) }}

-- Валидность когорт retention (TODO 2.3): cohort_size > 0; активных
-- пользователей ячейки не может быть больше размера когорты; заказов
-- в ячейке не меньше, чем активных пользователей.
-- Generic-тест retention_rate 0..1 проверяет уже округлённую до 4 знаков
-- долю — этот тест проверяет счётчики до округления (cohort_size > 0 и
-- active_users <= cohort_size).
select
    cohort_month,
    months_since_first,
    active_users,
    orders_count,
    cohort_size
from {{ ref('fct_user_retention') }}
where cohort_size <= 0
   or active_users <= 0
   or active_users > cohort_size
   or orders_count < active_users