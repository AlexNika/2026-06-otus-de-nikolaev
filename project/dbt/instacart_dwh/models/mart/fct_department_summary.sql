-- marts/fct_department_summary.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    tags=['mart', 'mv_heavy'],
    indexes=[{'columns': ['department_id'], 'unique': True}]
) }}

SELECT p.department_id,
       p.department_name,
       COUNT(DISTINCT p.product_id)                     AS products_count,
       COUNT(*)                                         AS times_ordered,
       COUNT(DISTINCT o.user_id)                        AS unique_buyers,
       ROUND(
               AVG(CASE WHEN op.reordered THEN 1 ELSE 0 END),
               4
       )                                                AS reorder_rate,
       ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC)       AS rank_by_orders
FROM {{ ref('fct_order_items') }} op
         JOIN {{ ref('fct_orders') }} o
              ON op.order_id = o.order_id
         JOIN {{ ref('dim_products') }} p
              ON op.product_id = p.product_id
GROUP BY p.department_id, p.department_name
