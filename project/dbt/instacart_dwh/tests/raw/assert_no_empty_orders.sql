-- Бизнес-правило (TODO 2.3): каждый заказ в raw.orders обязан иметь хотя бы
-- одну строку в raw.order_products — «пустых» заказов быть не должно.
-- eval_set='test' отфильтрован ещё в data_preparation.py именно потому,
-- что у него нет order_products; этот тест — guard инварианта на raw-слое.
-- Анти-join по order_id (idx_raw_order_products_order_id / hash anti-join).
-- Подхватывается селектором source:* DAG-а instacart_transform_v2.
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