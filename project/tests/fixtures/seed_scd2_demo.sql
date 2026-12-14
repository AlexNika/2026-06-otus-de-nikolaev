-- tests/fixtures/seed_scd2_demo.sql
-- Управляемая демонстрация SCD Type 2 в dds.dim_users (TODO 2.6, notes.md#N9).
-- Запуск: bash scripts/demo_scd2.sh (БД instacart_scd2_demo, инструкция docs/scd2_demo.md).
--
-- Сценарий: повторная доставка батча 0 с «опоздавшим» заказом пользователя 30.
-- Инвариант проекта сохранён: все заказы пользователя живут в одном батче
-- (user_id % 30 = 0 для 30 и 60), поэтому многоверсионность возникает только
-- при ПЕРЕЗАГРУЗКЕ батча с новыми данными — как это делает instacart_batch_load_v2
-- (DELETE WHERE _batch_num + COPY). Фикстура идемпотентна: полная перезагрузка
-- батча 0 при каждом вызове.
--
-- psql-переменная load_extra_order:
--   false — этап 1: у пользователя 30 три заказа (1001..1003);
--   true  — этап 2: та же доставка + «опоздавший» заказ 1004 (order_number 4).
-- Пользователь 60 не меняется между этапами — контроль: новая версия НЕ создаётся.
--
-- Синтетические даты (staging.stg_orders, якорь order_anchor_date = 2026-01-15):
--   этап 1: заказ 1003 -> 2026-01-15, 1002 -> 2026-01-01, 1001 -> 2025-12-25;
--   этап 2: заказ 1004 -> 2026-01-15, 1003 -> 2026-01-08, 1002 -> 2025-12-25,
--           1001 -> 2025-12-18 (добавление последнего заказа сдвигает всю ось).
-- Ожидаемая история SCD2 пользователя 30 после этапа 2:
--   v1: valid_from 2025-12-25, valid_to 2026-01-15, current_flag false, total_orders 3;
--   v2: valid_from 2026-01-15, valid_to NULL,     current_flag true,  total_orders 4.

-- Минимальные справочники (идемпотентно)
INSERT INTO raw.departments (department_id, department, _file_name) VALUES
    (1, 'produce', 'scd2_demo')
ON CONFLICT (department_id) DO NOTHING;

INSERT INTO raw.aisles (aisle_id, aisle, _file_name) VALUES
    (1, 'fresh fruits', 'scd2_demo'),
    (2, 'milk', 'scd2_demo')
ON CONFLICT (aisle_id) DO NOTHING;

INSERT INTO raw.products (product_id, product_name, aisle_id, department_id, _file_name) VALUES
    (1, 'Banana', 1, 1, 'scd2_demo'),
    (2, 'Whole Milk', 2, 1, 'scd2_demo'),
    (3, 'Organic Strawberries', 1, 1, 'scd2_demo')
ON CONFLICT (product_id) DO NOTHING;

-- Полная перезагрузка батча 0 (семантика instacart_batch_load_v2)
DELETE FROM raw.order_products WHERE _batch_num = 0;
DELETE FROM raw.orders WHERE _batch_num = 0;

-- Пользователь 30: 3 заказа на обоих этапах (+ 1004 на этапе 2)
INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (1001, 30, 'prior', 1, 0, 10, NULL, 0, 'scd2_demo'),
    (1002, 30, 'prior', 2, 1, 16, 7,   0, 'scd2_demo'),
    (1003, 30, 'prior', 3, 6, 9,  14,  0, 'scd2_demo');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (1001, 1, 1, 0, 'prior', 0, 'scd2_demo'),
    (1001, 2, 2, 0, 'prior', 0, 'scd2_demo'),
    (1002, 1, 1, 1, 'prior', 0, 'scd2_demo'),
    (1002, 3, 2, 0, 'prior', 0, 'scd2_demo'),
    (1003, 2, 1, 1, 'prior', 0, 'scd2_demo'),
    (1003, 3, 2, 1, 'prior', 0, 'scd2_demo');

-- Пользователь 60: 2 заказа, НЕ меняется между этапами (контроль SCD2)
INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (2001, 60, 'prior', 1, 2, 8,  NULL, 0, 'scd2_demo'),
    (2002, 60, 'prior', 2, 4, 18, 10,   0, 'scd2_demo');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (2001, 1, 1, 0, 'prior', 0, 'scd2_demo'),
    (2001, 2, 2, 0, 'prior', 0, 'scd2_demo'),
    (2002, 2, 1, 1, 'prior', 0, 'scd2_demo'),
    (2002, 3, 2, 0, 'prior', 0, 'scd2_demo');

\if :load_extra_order
-- «Опоздавший» заказ пользователя 30 в ТОМ ЖЕ батче 0 (перезагрузка батча):
-- агрегаты меняются (total_orders 3->4, total_order_items 6->8, first_order_date),
-- last_order_date остаётся на якоре 2026-01-15 > valid_from текущей версии.
INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (1004, 30, 'train', 4, 3, 12, 7, 0, 'scd2_demo');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (1004, 1, 1, 1, 'train', 0, 'scd2_demo'),
    (1004, 3, 2, 0, 'train', 0, 'scd2_demo');
\endif

-- Журнал загрузок (идемпотентно, как в seed_raw.sql)
TRUNCATE TABLE raw.load_log;
INSERT INTO raw.load_log (batch_num, operation, status, orders_loaded, order_products_loaded, deleted_orders, deleted_order_products, duration_seconds, started_at, finished_at)
VALUES
    (NULL, 'load_reference', 'success', 0, 0, 0, 0, 0.1, now(), now()),
    (0, 'load_batch', 'success', 0, 0, 0, 0, 0.1, now(), now());