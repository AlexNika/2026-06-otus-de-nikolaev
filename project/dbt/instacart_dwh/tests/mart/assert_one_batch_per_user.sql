{{ config(tags=['mart']) }}

-- Гарантия корректности delete+insert incremental в mart:
-- все заказы пользователя должны жить в одном батче.
select user_id
from {{ ref('fct_orders') }}
group by user_id
having count(distinct src_batch_num) > 1
