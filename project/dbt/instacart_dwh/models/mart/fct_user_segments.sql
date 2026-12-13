-- marts/fct_user_segments.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['user_id'], 'unique': True}]
) }}

-- RFM-подобная сегментация клиентов без стоимостных метрик. Зерно: user_id.
-- Особенность датасета: order_date восстановлены от якорной даты, поэтому
-- последний заказ каждого пользователя приходится на var('order_anchor_date')
-- и recency_days = 0 у всех (аналогично retention ~ 1.0 в fct_user_retention).
-- Сегменты поэтому строятся по Frequency (total_orders) и лояльности
-- (user_reorder_rate); пороги настраиваются через vars в dbt_project.yml.
-- favorite_department — департамент с наибольшим числом купленных позиций
-- (при равенстве — меньший department_id).
WITH user_orders AS (
    SELECT
        user_id,
        MIN(order_date)                           AS first_order_date,
        MAX(order_date)                           AS last_order_date,
        COUNT(*)                                  AS total_orders,
        SUM(items_count)                          AS total_items,
        ROUND(AVG(items_count), 2)                AS avg_basket_size,
        ROUND(
            AVG(days_since_prior_order) FILTER (WHERE order_number > 1),
            2
        )                                         AS avg_days_between_orders,
        ROUND(
            SUM(reordered_items_count)::numeric / NULLIF(SUM(items_count), 0),
            4
        )                                         AS user_reorder_rate
    FROM {{ ref('fct_orders_enriched') }}
    GROUP BY user_id
),

favorite_dept AS (
    SELECT
        user_id,
        department_id,
        ROW_NUMBER() OVER (
            PARTITION BY user_id
            ORDER BY COUNT(*) DESC, department_id
        ) AS rn
    FROM {{ ref('fct_order_items_enriched') }}
    GROUP BY user_id, department_id
)

SELECT
    uo.user_id,
    date '{{ var("order_anchor_date", "2026-01-15") }}' - uo.last_order_date
                                                  AS recency_days,
    uo.first_order_date,
    uo.last_order_date,
    uo.total_orders,
    uo.total_items,
    uo.avg_basket_size,
    uo.avg_days_between_orders,
    uo.user_reorder_rate,
    fd.department_id                              AS favorite_department_id,
    d.department_name                             AS favorite_department,
    CASE
        WHEN uo.total_orders >= {{ var('segment_champions_min_orders', 30) | int }}
         AND uo.user_reorder_rate >= {{ var('segment_champions_min_reorder_rate', 0.6) | float }}
            THEN 'Champions'
        WHEN uo.total_orders >= {{ var('segment_loyal_min_orders', 10) | int }}
         AND uo.user_reorder_rate >= {{ var('segment_loyal_min_reorder_rate', 0.4) | float }}
            THEN 'Loyal'
        WHEN uo.total_orders >= {{ var('segment_regular_min_orders', 4) | int }}
            THEN 'Regular'
        ELSE 'Occasional / At Risk'
    END                                           AS user_segment
FROM user_orders uo
LEFT JOIN favorite_dept fd
    ON uo.user_id = fd.user_id
    AND fd.rn = 1
LEFT JOIN {{ ref('dim_departments') }} d
    ON fd.department_id = d.department_id