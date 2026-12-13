-- marts/fct_aisle_summary.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['aisle_id'], 'unique': True}]
) }}

-- department_id/name берутся из dds.dim_products (полка принадлежит ровно
-- одному департаменту) — отдельный JOIN dim_departments не нужен.
SELECT
    p.aisle_id,
    p.aisle_name,
    p.department_id,
    p.department_name,
    COUNT(DISTINCT p.product_id)                                              AS products_count,
    COUNT(*)                                                                  AS times_ordered,
    COUNT(DISTINCT o.user_id)                                                 AS unique_buyers,
    ROUND(
        AVG(CASE WHEN op.reordered THEN 1 ELSE 0 END),
        4
    )                                                                         AS reorder_rate,
    ROW_NUMBER() OVER (PARTITION BY p.department_id ORDER BY COUNT(*) DESC)   AS rank_by_orders_in_dept
FROM {{ ref('fct_order_items') }} op
        JOIN {{ ref('fct_orders') }} o
            ON op.order_id = o.order_id
        JOIN {{ ref('dim_products') }} p
            ON op.product_id = p.product_id
GROUP BY
    p.aisle_id, p.aisle_name, p.department_id, p.department_name
