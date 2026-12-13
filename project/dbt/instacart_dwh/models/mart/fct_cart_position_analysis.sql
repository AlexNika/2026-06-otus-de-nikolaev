-- marts/fct_cart_position_analysis.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['product_id'], 'unique': True}]
) }}

SELECT
    op.product_id,
    p.product_name,
    p.aisle_id,
    p.aisle_name,
    p.department_id,
    p.department_name,

    COUNT(*) AS times_ordered,

    COUNT(DISTINCT o.user_id) AS unique_buyers,

    ROUND(AVG(op.add_to_cart_order), 2) AS avg_cart_position,

    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY op.add_to_cart_order)
        AS median_cart_position,

    COUNT(*) FILTER (WHERE op.add_to_cart_order = 1) AS first_position_count,

    ROUND(
        COUNT(*) FILTER (WHERE op.add_to_cart_order = 1)::numeric
        / NULLIF(COUNT(*), 0),
        4
    ) AS first_position_rate,

    ROUND(
        AVG(CASE WHEN op.reordered THEN 1 ELSE 0 END),
        4
    ) AS reorder_rate

FROM {{ ref('fct_order_items') }} op
        JOIN {{ ref('fct_orders') }} o
            ON o.order_id = op.order_id
        JOIN {{ ref('dim_products') }} p
            ON p.product_id = op.product_id
GROUP BY
    op.product_id, p.product_name, p.aisle_id, p.aisle_name,
    p.department_id, p.department_name
