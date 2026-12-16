-- marts/fct_user_segments.sql
{{ config(
    materialized='incremental',
    unique_key='user_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_user_segments_user_id', this, 'user_id') }}",
        "ANALYZE {{ this }}"
    ]
) }}

-- RFM-подобная сегментация клиентов без стоимостных метрик. Зерно: user_id.
-- incremental (delete+insert по src_batch_num): все заказы и позиции
-- пользователя гарантированно лежат в одном батче (инвариант user_id % 30,
-- тест assert_one_batch_per_user), кросс-пользовательских метрик нет –
-- пересчитывать все 33.8M строк на каждом батче не нужно (ревью 13.12:
-- materialized_view стоил ~7 мин на прогон, incremental ~15 с/батч).
-- src_batch_num сохраняется в витрине (lineage батча, как у прочих фактов);
-- батч-сканы enriched опираются на idx_fct_orders_enriched_batch_num и
-- idx_fct_order_items_enriched_batch_num (post_hook обеих моделей).
--
-- Особенность датасета: order_date восстановлены от якорной даты, поэтому
-- последний заказ каждого пользователя приходится на var('order_anchor_date')
-- и recency_days = 0 у всех (аналогично retention ~ 1.0 в fct_user_retention).
-- Сегменты поэтому строятся по Frequency (total_orders) и лояльности
-- (user_reorder_rate); пороги настраиваются через vars в dbt_project.yml.
-- recency_days считается от MAX(order_date) витрины заказов, а не от var:
-- при согласованных переменных это та же якорная дата, но рассинхрон
-- order_anchor_date между dds- и mart-прогонами не даст отрицательных значений.
-- favorite_department – департамент с наибольшим числом купленных позиций
-- (при равенстве – меньший department_id); DISTINCT ON вместо WindowAgg.
WITH user_orders AS (
    SELECT
        user_id,
        MIN(order_date)                           AS first_order_date,
        MAX(order_date)                           AS last_order_date,
        MAX(src_batch_num)                        AS src_batch_num,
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
    {% if is_incremental() %}
    WHERE src_batch_num = {{ var('batch_num', -1) | int }}
    {% endif %}
    GROUP BY user_id
),

favorite_dept AS (
    SELECT DISTINCT ON (user_id)
        user_id,
        department_id
    FROM {{ ref('fct_order_items_enriched') }}
    {% if is_incremental() %}
    WHERE src_batch_num = {{ var('batch_num', -1) | int }}
    {% endif %}
    GROUP BY user_id, department_id
    ORDER BY user_id, COUNT(*) DESC, department_id
)

SELECT
    uo.user_id,
    uo.src_batch_num,
    (SELECT MAX(order_date) FROM {{ ref('fct_orders_enriched') }})  -- noqa: RF02
        - uo.last_order_date                      AS recency_days,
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
-- INNER JOIN под not_null-контракт favorite_department*: пустых корзин в
-- датасете нет (guarded тестами items_count >= 1), каждый пользователь имеет
-- позиции и валидный департамент; при нарушении инварианта тесты упадут явно.
FROM user_orders uo
JOIN favorite_dept fd
    ON uo.user_id = fd.user_id
JOIN {{ ref('dim_departments') }} d
    ON fd.department_id = d.department_id
