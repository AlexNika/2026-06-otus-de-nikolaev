-- marts/fct_daily_orders_kpi.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['order_date'], 'unique': True}]
) }}

-- Дневные KPI для Executive Overview в DataLens. Зерно: order_date.
-- Календарные атрибуты (year/month/week_start/dow/is_weekend) берутся из
-- dds.dim_date по order_date, т.е. консистентны с синтетической осью времени
-- (в отличие от fct_hourly_order_patterns, где используется сырой order_dow).
-- new_users — пользователи, чей первый заказ (dim_users_current.first_order_date)
-- пришёлся на этот день; returning_users = active_users - new_users.
WITH daily AS (
    SELECT
        o.order_date,
        COUNT(*)                      AS orders_count,
        COUNT(DISTINCT o.user_id)     AS active_users,
        COUNT(DISTINCT o.user_id) FILTER (
            WHERE o.order_date = u.first_order_date
        )                             AS new_users,
        SUM(o.items_count)            AS total_items,
        ROUND(AVG(o.items_count), 2)  AS avg_basket_size,
        ROUND(AVG(o.reorder_rate), 4) AS avg_reorder_rate
    FROM {{ ref('fct_orders_enriched') }} o
    JOIN {{ ref('dim_users_current') }} u
        ON o.user_id = u.user_id
    GROUP BY o.order_date
)

SELECT
    d.order_date,
    cal.year,
    cal.month,
    date_trunc('week', d.order_date)::date AS week_start,
    cal.day_of_week::integer               AS dow,
    cal.is_weekend,
    d.orders_count,
    d.active_users,
    d.new_users,
    d.active_users - d.new_users           AS returning_users,
    d.total_items,
    d.avg_basket_size,
    d.avg_reorder_rate
FROM daily d
JOIN {{ ref('dim_date') }} cal
    ON d.order_date = cal.date