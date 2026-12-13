-- marts/fct_reorder_summary.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    tags=['mart', 'mv_heavy'],
    indexes=[{'columns': ['product_id'], 'unique': True}]
) }}

WITH product_stats AS (
    SELECT
        p.product_id,
        p.product_name,
        p.aisle_id,
        p.aisle_name,
        p.department_id,
        p.department_name,
        COUNT(*)                                          AS total_orders_with_product,
        SUM(CASE WHEN op.reordered THEN 1 ELSE 0 END)     AS reorder_count,
        ROUND(
            SUM(CASE WHEN op.reordered THEN 1 ELSE 0 END)::numeric / NULLIF(COUNT(*), 0),
            4
        )                                                 AS reorder_rate
    FROM {{ ref('fct_order_items') }} op
    JOIN {{ ref('dim_products') }} p
        ON op.product_id = p.product_id
    GROUP BY
        p.product_id, p.product_name, p.aisle_id, p.aisle_name,
        p.department_id, p.department_name
)

SELECT
    product_id,
    product_name,
    aisle_id,
    aisle_name,
    department_id,
    department_name,
    total_orders_with_product,
    reorder_count,
    reorder_rate,
    ROW_NUMBER() OVER (ORDER BY reorder_rate DESC)             AS rank_by_reorder_rate,
    ROW_NUMBER() OVER (ORDER BY total_orders_with_product DESC) AS rank_by_total_orders
FROM product_stats
