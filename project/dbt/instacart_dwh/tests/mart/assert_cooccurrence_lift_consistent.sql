{{ config(tags=['mart', 'mv_heavy']) }}

-- Корректность метрик Association Rules (TODO 2.3): тождество
--   lift = confidence_a_to_b * confidence_b_to_a / support
-- (алгебраически равно support / (support_a * support_b) из определения MV).
-- Диапазоны lift > 0 и support/confidence 0..1 уже проверяются generic-тестами;
-- этот тест сверяет взаимную согласованность округлённых значений.
-- Допуск учитывает округление (support/confidence — 6 знаков, ошибка <= 5e-7;
-- lift — 4 знака, ошибка <= 5e-5):
--   |lift - ca*cb/s| <= 5e-5 + 5e-7*(ca + cb + lift)/s.
-- Тег mv_heavy исключает тест из per-batch прогона marts-DAG — как и саму MV
-- (REFRESH и тесты тяжёлых кросс-батчевых витрин только в full-refresh/nightly).
select
    product_id_a,
    product_id_b,
    support,
    confidence_a_to_b,
    confidence_b_to_a,
    lift
from {{ ref('fct_product_cooccurrence') }}
where abs(lift - confidence_a_to_b * confidence_b_to_a / nullif(support, 0))
      > 0.00005 + 0.0000005 * (confidence_a_to_b + confidence_b_to_a + lift) / nullif(support, 0)