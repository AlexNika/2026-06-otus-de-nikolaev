-- marts/fct_aisle_summary.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    tags=['mart', 'mv_heavy'],
    indexes=[{'columns': ['aisle_id'], 'unique': True}]
) }}

-- Агрегация по целочисленным (aisle_id, department_id) напрямую из enriched
-- (все ключи уже внутри): без join fct_order_items × fct_orders × dim_products
-- до агрегации и без текстовых имён в Sort 33.8M строк (ревью 13.12).
-- department_id/name: полка принадлежит ровно одному департаменту
-- (инвариант guarded unique-тестом по aisle_id); имена – после агрегации.
WITH aisle_agg AS (
    SELECT
        aisle_id,
        department_id,
        COUNT(DISTINCT product_id)                 AS products_count,
        COUNT(*)                                   AS times_ordered,
        COUNT(DISTINCT user_id)                    AS unique_buyers,
        ROUND(
            AVG(CASE WHEN reordered THEN 1 ELSE 0 END),
            4
        )                                          AS reorder_rate
    FROM {{ ref('fct_order_items_enriched') }}
    GROUP BY aisle_id, department_id
)

SELECT
    a.aisle_id,
    al.aisle_name,
    a.department_id,
    d.department_name,
    a.products_count,
    a.times_ordered,
    a.unique_buyers,
    a.reorder_rate,
    ROW_NUMBER() OVER (
        PARTITION BY a.department_id
        ORDER BY a.times_ordered DESC, a.aisle_id
    )                                              AS rank_by_orders_in_dept
FROM aisle_agg a
JOIN {{ ref('dim_aisles') }} al
    ON a.aisle_id = al.aisle_id
JOIN {{ ref('dim_departments') }} d
    ON a.department_id = d.department_id
