-- marts/fct_product_cooccurrence.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    tags=['mart', 'mv_heavy'],
    indexes=[{'columns': ['product_id_a', 'product_id_b'], 'unique': True}],
    pre_hook=["SET LOCAL work_mem = '256MB'"]
) }}

-- Пары товаров в одной корзине + метрики Association Rules:
--   support           = доля корзин с парой (co_occurrence_count / baskets_total);
--   confidence_a_to_b = доля корзин с A, в которых есть B;
--   confidence_b_to_a = доля корзин с B, в которых есть A;
--   lift              = support / (support_a * support_b); lift > 1 — товары
--                       встречаются вместе чаще, чем при независимости.
-- baskets_with_product считается как COUNT(*): в fct_order_items уникален
-- order_product_sk = '<order_id>:<product_id>', т.е. товар встречается
-- в заказе не более одного раза (инвариант guarded unique-тестом).
--
-- Производительность (ревью 13.12, замеры EXPLAIN на полных данных):
-- self-join порождает ~249 млн промежуточных пар; HashAggregate планирует
-- 128 партиций и при work_mem=64MB массивно льёт их во временные файлы.
-- SET LOCAL work_mem='256MB' в pre-hook действует только в транзакции этой
-- модели (хуки и CREATE MV идут в одной транзакции dbt-postgres): партиции
-- 128 -> 32, spill резко меньше. 256MB, а не 512MB: DSM-сегменты parallel
-- agg = work_mem × (лидер + воркеры) × число узлов должны помещаться в
-- shm_size контейнера (4gb); при 512MB ловили ENOSPC resize DSM.
-- Запускать при 1-2 потоках dbt. Тег mv_heavy выносит модель из
-- per-batch прогона marts-DAG (REFRESH только в nightly/full-refresh).
-- Префильтр редких товаров (< min_support) НЕ даёт квадратичного выигрыша:
-- 45% товаров дают лишь ~1.3% позиций и ~2.5% пар (см. notes.md#N16).
WITH baskets AS (
    SELECT COUNT(*) AS baskets_total
    FROM {{ ref('fct_orders') }}
),

product_baskets AS (
    SELECT
        product_id,
        COUNT(*) AS baskets_with_product
    FROM {{ ref('fct_order_items') }}
    GROUP BY product_id
),

pairs AS (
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
    pa.aisle_id                    AS aisle_id_a,
    pa.department_id               AS department_id_a,
    pa.department_name             AS department_name_a,
    pr.product_id_b,
    pb.product_name                AS product_name_b,
    pb.aisle_id                    AS aisle_id_b,
    pb.department_id               AS department_id_b,
    pb.department_name             AS department_name_b,
    pr.co_occurrence_count,
    ROUND(
        pr.co_occurrence_count::numeric / NULLIF(b.baskets_total, 0),
        6
    )                              AS support,
    ROUND(
        pr.co_occurrence_count::numeric / NULLIF(ba.baskets_with_product, 0),
        6
    )                              AS confidence_a_to_b,
    ROUND(
        pr.co_occurrence_count::numeric / NULLIF(bb.baskets_with_product, 0),
        6
    )                              AS confidence_b_to_a,
    ROUND(
        pr.co_occurrence_count::numeric * b.baskets_total
        / NULLIF(ba.baskets_with_product::numeric * bb.baskets_with_product, 0),
        4
    )                              AS lift,
    ROW_NUMBER() OVER (
        ORDER BY pr.co_occurrence_count DESC, pr.product_id_a, pr.product_id_b
    )                              AS rank_by_cooccurrence
FROM pairs pr
JOIN {{ ref('dim_products') }} pa
    ON pr.product_id_a = pa.product_id
JOIN {{ ref('dim_products') }} pb
    ON pr.product_id_b = pb.product_id
JOIN product_baskets ba
    ON pr.product_id_a = ba.product_id
JOIN product_baskets bb
    ON pr.product_id_b = bb.product_id
CROSS JOIN baskets b