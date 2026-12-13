{{ config(tags=['mart']) }}

-- Витрина fct_daily_orders_kpi не теряет и не дублирует заказы относительно
-- fct_orders_enriched: сумма orders_count = числу заказов,
-- сумма total_items = сумме items_count.
select 1 as failed
where (select coalesce(sum(orders_count), 0) from {{ ref('fct_daily_orders_kpi') }})
        <> (select count(*) from {{ ref('fct_orders_enriched') }})
   or (select coalesce(sum(total_items), 0) from {{ ref('fct_daily_orders_kpi') }})
        <> (select coalesce(sum(items_count), 0) from {{ ref('fct_orders_enriched') }})