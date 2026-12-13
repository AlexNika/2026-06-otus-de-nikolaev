-- marts/fct_product_popularity.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['product_id'], 'unique': True}]
) }}

WITH total_orders AS (
    SELECT COUNT(DISTINCT order_id) AS orders_total
    FROM {{ ref('fct_orders') }}
)

SELECT
    p.product_id,
    p.product_name,
    p.aisle_id,
    p.aisle_name,
    p.department_id,
    p.department_name,
    COUNT(*)                                          AS times_ordered,
    COUNT(DISTINCT o.user_id)                         AS unique_buyers,
    ROUND(AVG(op.add_to_cart_order), 2)               AS avg_cart_position,
    ROUND(
        COUNT(*)::numeric / NULLIF(MAX(t.orders_total), 0),
        6
    )                                                 AS share_of_orders,
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC)        AS popularity_rank
FROM {{ ref('fct_order_items') }} op
JOIN {{ ref('fct_orders') }} o
    ON op.order_id = o.order_id
JOIN {{ ref('dim_products') }} p
    ON op.product_id = p.product_id
CROSS JOIN total_orders t
GROUP BY
    p.product_id, p.product_name, p.aisle_id, p.aisle_name,
    p.department_id, p.department_name
