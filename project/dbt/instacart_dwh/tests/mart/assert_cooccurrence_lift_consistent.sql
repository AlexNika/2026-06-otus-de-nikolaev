{{ config(tags=['mart', 'mv_heavy']) }}

-- Корректность метрик Association Rules (TODO 2.3): тождество
--   lift = confidence_a_to_b * confidence_b_to_a / support
-- (алгебраически равно support / (support_a * support_b) из определения MV).
-- Диапазоны lift > 0 и support/confidence 0..1 уже проверяются generic-тестами;
-- этот тест сверяет взаимную согласованность округлённых значений.
--
-- Допуск — ЗАМКНУТАЯ форма без деления на малый support (ревью 14.12):
-- сверяем |lift*s - ca*cb| вместо |lift - ca*cb/s|. Тождество до округления
-- точное (L_t*s_t = ca_t*cb_t = count^2/(ba*bb)), поэтому при ошибках
-- округления ε = 5e-7 (support/confidence, 6 знаков) и δ = 5e-5 (lift, 4 знака):
--   |L*s - ca*cb| <= δ*s + ε*(L + ca + cb) + 3*δ*ε + 3*ε²
-- (вторые порядки учитывают, что сами L/ca/cb/s в правой части округлены).
-- Прежняя линейная форма делила на округлённый s и не была строгой границей:
-- при s ~ 1.5e-5 поправка s/(s-ε) ~ +3.5% могла дать ложный FAIL.
-- Проверено на полной БД (600 388 пар): violations = 0, max_ratio = 0.996.
--
-- support = 0: легитимное округление до нуля (min_support=1 на 3.35M заказов)
-- мультипликативная форма допускает естественно (член ε*L доминирует над
-- ca*cb = count²/(ba*bb)); битый нулевой support при заметных ca/cb даёт FAIL.
-- NULL-колонки не проходят молча (явный guard ниже, не только generic not_null).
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
where support is null
   or confidence_a_to_b is null
   or confidence_b_to_a is null
   or lift is null
   or abs(lift * support - confidence_a_to_b * confidence_b_to_a)
      > 0.00005 * support
        + 0.0000005 * (lift + confidence_a_to_b + confidence_b_to_a)
        + 3 * 0.00005 * 0.0000005
        + 3 * 0.0000005 * 0.0000005