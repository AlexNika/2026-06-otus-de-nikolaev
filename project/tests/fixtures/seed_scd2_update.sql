-- tests/fixtures/seed_scd2_update.sql
-- CI-сценарий SCD Type 2 для dds.dim_users (TODO 5.2).
-- Применяется ПОСЛЕ первичной сборки батчей 0/1 (scripts/ci_smoke_dbt.sh):
-- «опоздавший» заказ 1005 пользователя 30 доставляется повторной загрузкой
-- ТОГО ЖЕ батча 0 (семантика instacart_batch_load_v2: DELETE + COPY батча).
-- Инвариант проекта сохранён: user_id % 30 = 0, все заказы пользователя — в батче 0.
--
-- Ожидаемая история SCD2 пользователя 30 (якорь order_anchor_date = 2026-01-15):
--   v1: valid_from 2025-12-18, valid_to 2026-01-15, current_flag false, total_orders 4;
--   v2: valid_from 2026-01-15, valid_to NULL,     current_flag true,  total_orders 5.
-- Пользователь 60 не меняется — контроль: новая версия НЕ создаётся.
-- Идемпотентна: заказ 1005 и его позиции удаляются перед вставкой.

DELETE FROM raw.order_products WHERE order_id = 1005;
DELETE FROM raw.orders WHERE order_id = 1005;

INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (1005, 30, 'train', 5, 2, 11, 7, 0, 'fixture_scd2');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (1005, 1, 1, 1, 'train', 0, 'fixture_scd2'),
    (1005, 6, 2, 0, 'train', 0, 'fixture_scd2');

-- Журнал загрузок: новая success-строка батча 0 (append, не TRUNCATE —
-- latest_success_log берёт самую свежую по id DESC). _load_dt = now() → свежий.
INSERT INTO raw.load_log (batch_num, operation, status, orders_loaded, order_products_loaded, deleted_orders, deleted_order_products, duration_seconds, started_at, finished_at)
VALUES
    (0, 'load_batch', 'success', 1, 2, 0, 0, 0.1, now(), now());