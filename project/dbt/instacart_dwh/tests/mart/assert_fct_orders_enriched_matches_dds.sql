{{ config(tags=['mart']) }}

-- Март fct_orders_enriched не теряет и не дублирует строки относительно dds:
-- число заказов совпадает с dds.fct_orders, сумма items_count – с числом строк dds.fct_order_items.
select 1 as failed
where (select count(*) from {{ ref('fct_orders_enriched') }})
        <> (select count(*) from {{ ref('fct_orders') }})
   or (select coalesce(sum(items_count), 0) from {{ ref('fct_orders_enriched') }})
        <> (select count(*) from {{ ref('fct_order_items') }})
