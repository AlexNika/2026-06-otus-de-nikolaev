-- marts/fct_product_popularity.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    tags=['mart', 'mv_heavy'],
    indexes=[{'columns': ['product_id'], 'unique': True}]
) }}

-- Двухэтапная агрегация по целочисленным ключам: (product_id, user_id) ->
-- product_id, один скан enriched. Заменяет COUNT(DISTINCT o.user_id) с
-- сортировкой 33.8M строк шириной 83 байта (product_name/aisle_name/...)
-- и join fct_order_items × fct_orders до агрегации (ревью 13.12: EXPLAIN
-- 6.69M -> ~2.7M cost). Текстовые имена присоединяются ПОСЛЕ агрегации
-- (49k строк вместо 33.8M).
WITH pair_agg AS (
    SELECT
        product_id,
        user_id,
        COUNT(*)               AS lines_count,
        SUM(add_to_cart_order) AS cart_position_sum
    FROM {{ ref('fct_order_items_enriched') }}
    GROUP BY product_id, user_id
),

product_agg AS (
    SELECT
        product_id,
        SUM(lines_count)       AS times_ordered,
        COUNT(*)               AS unique_buyers,
        SUM(cart_position_sum) AS cart_position_sum
    FROM pair_agg
    GROUP BY product_id
),

total_orders AS (
    SELECT COUNT(*) AS orders_total
    FROM {{ ref('fct_orders') }}
)

SELECT
    p.product_id,
    p.product_name,
    p.aisle_id,
    p.aisle_name,
    p.department_id,
    p.department_name,
    a.times_ordered,
    a.unique_buyers,
    ROUND(
        a.cart_position_sum::numeric / NULLIF(a.times_ordered, 0),
        2
    )                                                 AS avg_cart_position,
    ROUND(
        a.times_ordered::numeric / NULLIF(t.orders_total, 0),
        6
    )                                                 AS share_of_orders,
    ROW_NUMBER() OVER (ORDER BY a.times_ordered DESC, p.product_id) AS popularity_rank
FROM product_agg a
JOIN {{ ref('dim_products') }} p
    ON a.product_id = p.product_id
CROSS JOIN total_orders t