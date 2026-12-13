-- marts/fct_product_cooccurrence.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['product_id_a', 'product_id_b'], 'unique': True}]
) }}

WITH pairs AS (
    SELECT
        a.product_id AS product_id_a,
        b.product_id AS product_id_b,
        COUNT(*)     AS co_occurrence_count
    FROM {{ ref('fct_order_items') }} a
    JOIN {{ ref('fct_order_items') }} b
        ON a.order_id = b.order_id
        AND a.product_id < b.product_id
    GROUP BY a.product_id, b.product_id
    HAVING COUNT(*) >= {{ var('cooccurrence_min_support', 50) | int }}
)

SELECT
    pr.product_id_a,
    pa.product_name                AS product_name_a,
    pa.department_name             AS department_name_a,
    pr.product_id_b,
    pb.product_name                AS product_name_b,
    pb.department_name             AS department_name_b,
    pr.co_occurrence_count,
    ROW_NUMBER() OVER (ORDER BY pr.co_occurrence_count DESC) AS rank_by_cooccurrence
FROM pairs pr
JOIN {{ ref('dim_products') }} pa
    ON pr.product_id_a = pa.product_id
JOIN {{ ref('dim_products') }} pb
    ON pr.product_id_b = pb.product_id
