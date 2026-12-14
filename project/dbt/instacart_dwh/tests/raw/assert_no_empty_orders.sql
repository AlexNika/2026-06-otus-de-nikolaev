-- Бизнес-правило (TODO 2.3): каждый заказ в raw.orders обязан иметь хотя бы
-- одну строку в raw.order_products — «пустых» заказов быть не должно.
-- eval_set='test' отфильтрован ещё в data_preparation.py именно потому,
-- что у него нет order_products; этот тест — guard инварианта на raw-слое.
-- Подхватывается селектором source:* DAG-а instacart_transform_v2.
--
-- Побатчевый режим (batch_num >= 0): фильтруются ТОЛЬКО заказы (o._batch_num),
-- позиции намеренно без фильтра — если заказ попал в один батч, а его позиции
-- в другой, анти-join это поймает (инвариант: позиции заказа лежат в том же
-- батче; проверяем заказы батча против ВСЕХ raw.order_products).
-- Скан по idx_raw_orders_batch + idx_raw_order_products_order_id вместо
-- полного anti-join 3.35M × 33.8M на каждом из 30 батчей (ревью 14.12).
-- batch_num = -1 (ручной прогон без --vars) — проверка всех заказов.
{% set batch_num = var('batch_num', -1) | int %}
select
    o.order_id,
    o.user_id,
    o._batch_num
from {{ source('raw', 'orders') }} o
where not exists (
    select 1
    from {{ source('raw', 'order_products') }} op
    where op.order_id = o.order_id
)
{% if batch_num >= 0 %}
  and o._batch_num = {{ batch_num }}
{% endif %}