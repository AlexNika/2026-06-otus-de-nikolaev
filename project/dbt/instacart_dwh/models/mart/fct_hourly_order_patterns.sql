-- marts/fct_hourly_order_patterns.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['order_dow', 'order_hour_of_day'], 'unique': True}]
) }}

SELECT
    o.order_dow,
    dt.dow_name,
    o.order_hour_of_day,
    dt.is_weekend,
    dt.day_part,
    COUNT(DISTINCT o.order_id)        AS orders_count,
    COUNT(DISTINCT o.user_id)         AS unique_users,
    ROUND(AVG(o.items_count), 2)      AS avg_items_per_order,
    ROUND(AVG(o.reorder_rate), 4)     AS avg_reorder_rate
FROM {{ ref('fct_orders_enriched') }} o
JOIN {{ ref('dim_order_time') }} dt
    ON o.order_dow = dt.dow
    AND o.order_hour_of_day = dt.hour
GROUP BY 1, 2, 3, 4, 5
