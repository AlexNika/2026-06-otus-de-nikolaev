-- marts/fct_cart_position_analysis.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    tags=['mart', 'mv_heavy'],
    indexes=[{'columns': ['product_id'], 'unique': True}]
) }}

-- Агрегация по целочисленному product_id (сортировка для PERCENTILE_CONT
-- идёт по узкому ключу, без текстовых имён в Sort 33.8M строк); имена
-- присоединяются после агрегации. unique_buyers – двухэтапный
-- (product_id, user_id) -> product_id вместо COUNT(DISTINCT) (ревью 13.12).
-- Два скана enriched осознанны: percentile требует построчных значений,
-- buyers – дедупликации пар; оба агрегата hash-based, без широких сортировок.
WITH pair_agg AS (
    SELECT
        product_id,
        user_id
    FROM {{ ref('fct_order_items_enriched') }}
    GROUP BY product_id, user_id
),

buyers AS (
    SELECT
        product_id,
        COUNT(*) AS unique_buyers
    FROM pair_agg
    GROUP BY product_id
),

pos_agg AS (
    SELECT
        product_id,
        COUNT(*)                                   AS times_ordered,
        SUM(add_to_cart_order)                     AS cart_position_sum,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY add_to_cart_order)
                                                   AS median_cart_position,
        COUNT(*) FILTER (WHERE add_to_cart_order = 1) AS first_position_count,
        SUM(CASE WHEN reordered THEN 1 ELSE 0 END) AS reordered_count
    FROM {{ ref('fct_order_items_enriched') }}
    GROUP BY product_id
)

SELECT
    p.product_id,
    p.product_name,
    p.aisle_id,
    p.aisle_name,
    p.department_id,
    p.department_name,
    a.times_ordered,
    b.unique_buyers,
    ROUND(
        a.cart_position_sum::numeric / NULLIF(a.times_ordered, 0),
        2
    )                                              AS avg_cart_position,
    a.median_cart_position,
    a.first_position_count,
    ROUND(
        a.first_position_count::numeric / NULLIF(a.times_ordered, 0),
        4
    )                                              AS first_position_rate,
    ROUND(
        a.reordered_count::numeric / NULLIF(a.times_ordered, 0),
        4
    )                                              AS reorder_rate
FROM pos_agg a
JOIN buyers b
    ON a.product_id = b.product_id
JOIN {{ ref('dim_products') }} p
    ON a.product_id = p.product_id
