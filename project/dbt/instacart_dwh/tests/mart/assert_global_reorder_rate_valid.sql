{{ config(tags=['mart']) }}

-- Глобальный взвешенный reorder_rate (TODO 2.3): доля повторных покупок
-- по всем корзинам обязана быть в диапазоне 0..1 (поштучные и позаказные
-- generic-тесты 0..1 уже есть — этот проверяет метрику всего датасета).
-- Дополнительно cross-check: агрегат позиций (fct_order_items_enriched)
-- сходится с агрегатом заказов (fct_orders_enriched) — оба факта строятся
-- из одних и тех же dds-данных и не могут расходиться (расхождение ловит
-- осиротевшие позиции или потерянные корзины).
with items as (

    select
        count(*)                                   as items_total,
        sum(case when reordered then 1 else 0 end) as reordered_total
    from {{ ref('fct_order_items_enriched') }}

),

orders as (

    select
        coalesce(sum(items_count), 0)           as items_total,
        coalesce(sum(reordered_items_count), 0) as reordered_total
    from {{ ref('fct_orders_enriched') }}

)

select
    i.items_total,
    i.reordered_total,
    o.items_total as orders_items_total,
    round(i.reordered_total::numeric / nullif(i.items_total, 0), 6) as global_reorder_rate
from items i
cross join orders o
where i.items_total = 0
   or i.reordered_total::numeric / i.items_total not between 0 and 1
   or i.items_total <> o.items_total
   or i.reordered_total <> o.reordered_total