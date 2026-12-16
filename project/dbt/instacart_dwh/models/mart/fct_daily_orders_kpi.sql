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
-- new_users – заказы с order_number = 1 (плотная нумерация guarded тестом
-- assert_dense_order_number_per_user): ровно один на пользователя, отдельный
-- JOIN к dim_users_current не нужен (ревью 13.12: план дешевле в ~2 раза).
--
-- АРТЕФАКТ ЯКОРНОЙ ДАТЫ: последний заказ каждого пользователя восстановлен
-- на var('order_anchor_date') (2026-01-15), поэтому последний день содержит
-- ~40x заказов против соседних (209 701 против ~4 800) и 100% базы активных
-- пользователей. На графиках Executive Overview пик ожидаем, см. README.
--
-- avg_reorder_rate – НЕвзвешенное среднее по корзинам дня; для взвешенной
-- доли и корректной агрегации по неделям/месяцам в BI есть числитель
-- total_reordered_items и знаменатель total_items (усреднять avg_* по дням
-- математически некорректно – разное число заказов по дням).
WITH daily AS (
    SELECT
        o.order_date,
        COUNT(*)                          AS orders_count,
        COUNT(DISTINCT o.user_id)         AS active_users,
        COUNT(*) FILTER (
            WHERE o.order_number = 1
        )                                 AS new_users,
        SUM(o.items_count)                AS total_items,
        SUM(o.reordered_items_count)      AS total_reordered_items,
        ROUND(AVG(o.items_count), 2)      AS avg_basket_size,
        ROUND(AVG(o.reorder_rate), 4)     AS avg_reorder_rate
    FROM {{ ref('fct_orders_enriched') }} o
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
    d.total_reordered_items,
    d.avg_basket_size,
    d.avg_reorder_rate
FROM daily d
JOIN {{ ref('dim_date') }} cal
    ON d.order_date = cal.date
