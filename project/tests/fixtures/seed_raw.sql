-- tests/fixtures/seed_raw.sql
-- Мини-фикстура для smoke-прогона DWH на маленьком куске данных (без полного датасета).
-- Идемпотентна: справочники через ON CONFLICT DO NOTHING, факты — DELETE + INSERT.
-- Загрузка по шагам (psql-переменная load_batch1):
--   psql -v load_batch1=false -f seed_raw.sql   -- только батч 0 (первый прогон dbt)
--   psql -v load_batch1=true  -f seed_raw.sql   -- + батч 1 (incremental-прогон dbt)
-- Инвариант проекта сохранён: все заказы пользователя живут в одном батче
-- (user_id % 30): пользователи 30/60 -> батч 0, 31/61 -> батч 1.
-- Пары для cooccurrence подобраны под --vars '{"cooccurrence_min_support": 2}'.

-- Справочники
INSERT INTO raw.departments (department_id, department, _file_name) VALUES
    (1, 'produce', 'fixture'),
    (2, 'dairy eggs', 'fixture')
ON CONFLICT (department_id) DO NOTHING;

INSERT INTO raw.aisles (aisle_id, aisle, _file_name) VALUES
    (1, 'fresh fruits', 'fixture'),
    (2, 'milk', 'fixture'),
    (3, 'yogurt', 'fixture'),
    (4, 'packaged cheese', 'fixture')
ON CONFLICT (aisle_id) DO NOTHING;

INSERT INTO raw.products (product_id, product_name, aisle_id, department_id, _file_name) VALUES
    (1, 'Banana', 1, 1, 'fixture'),
    (2, 'Organic Strawberries', 1, 1, 'fixture'),
    (3, 'Whole Milk', 2, 2, 'fixture'),
    (4, 'Greek Yogurt', 3, 2, 'fixture'),
    (5, 'Blueberries', 1, 1, 'fixture'),
    (6, 'Cheddar Cheese', 4, 2, 'fixture')
ON CONFLICT (product_id) DO NOTHING;

-- Факты: пересоздаём оба батча целиком (идемпотентная перезагрузка)
DELETE FROM raw.order_products WHERE _batch_num IN (0, 1);
DELETE FROM raw.orders WHERE _batch_num IN (0, 1);

-- Батч 0: пользователи 30 (4 заказа) и 60 (4 заказа)
INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (1001, 30, 'prior', 1, 0, 10, NULL, 0, 'fixture'),
    (1002, 30, 'prior', 2, 1, 16, 7,   0, 'fixture'),
    (1003, 30, 'prior', 3, 6, 9,  14,  0, 'fixture'),
    (1004, 30, 'train', 4, 3, 12, 7,   0, 'fixture'),
    (2001, 60, 'prior', 1, 2, 8,  NULL, 0, 'fixture'),
    (2002, 60, 'prior', 2, 4, 18, 10,  0, 'fixture'),
    (2003, 60, 'prior', 3, 0, 11, 7,   0, 'fixture'),
    (2004, 60, 'train', 4, 5, 15, 21,  0, 'fixture');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (1001, 1, 1, 0, 'prior', 0, 'fixture'),
    (1001, 3, 2, 0, 'prior', 0, 'fixture'),
    (1002, 1, 1, 1, 'prior', 0, 'fixture'),
    (1002, 2, 2, 0, 'prior', 0, 'fixture'),
    (1002, 3, 3, 1, 'prior', 0, 'fixture'),
    (1003, 1, 1, 1, 'prior', 0, 'fixture'),
    (1003, 4, 2, 0, 'prior', 0, 'fixture'),
    (1004, 1, 1, 1, 'train', 0, 'fixture'),
    (1004, 2, 2, 1, 'train', 0, 'fixture'),
    (1004, 5, 3, 0, 'train', 0, 'fixture'),
    (2001, 2, 1, 0, 'prior', 0, 'fixture'),
    (2001, 4, 2, 0, 'prior', 0, 'fixture'),
    (2002, 2, 1, 1, 'prior', 0, 'fixture'),
    (2002, 6, 2, 0, 'prior', 0, 'fixture'),
    (2003, 1, 1, 0, 'prior', 0, 'fixture'),
    (2003, 2, 2, 1, 'prior', 0, 'fixture'),
    (2004, 2, 1, 1, 'train', 0, 'fixture'),
    (2004, 4, 2, 1, 'train', 0, 'fixture');

-- Пользователь 90 (батч 0): 2 заказа, низкий reorder rate — сегмент Regular
-- при smoke-порогах segment_regular_min_orders=2 (покрытие всех 4 сегментов).
INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (5001, 90, 'prior', 1, 2, 10, NULL, 0, 'fixture'),
    (5002, 90, 'train', 2, 4, 13, 9,   0, 'fixture');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (5001, 3, 1, 0, 'prior', 0, 'fixture'),
    (5001, 6, 2, 0, 'prior', 0, 'fixture'),
    (5002, 4, 1, 0, 'train', 0, 'fixture'),
    (5002, 6, 2, 1, 'train', 0, 'fixture');

-- Журнал загрузок: чистим перед вставкой (идемпотентность повторных прогонов);
-- TRUNCATE вместо DELETE без WHERE (смоук-БД, счётчики identity не важны)
TRUNCATE TABLE raw.load_log;
INSERT INTO raw.load_log (batch_num, operation, status, orders_loaded, order_products_loaded, deleted_orders, deleted_order_products, duration_seconds, started_at, finished_at)
VALUES
    (NULL, 'load_reference', 'success', 0, 0, 0, 0, 0.1, now(), now()),
    (0, 'load_batch', 'success', 10, 22, 0, 0, 0.1, now(), now());

\if :load_batch1
-- Батч 1: пользователи 31 (3 заказа) и 61 (1 заказ — NULL avg_days_between_orders)
INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES
    (3001, 31, 'prior', 1, 1, 9,  NULL, 1, 'fixture'),
    (3002, 31, 'prior', 2, 3, 14, 12,   1, 'fixture'),
    (3003, 31, 'train', 3, 6, 10, 7,    1, 'fixture'),
    (4001, 61, 'prior', 1, 4, 17, NULL, 1, 'fixture');

INSERT INTO raw.order_products (order_id, product_id, add_to_cart_order, reordered, _source, _batch_num, _file_name) VALUES
    (3001, 1, 1, 0, 'prior', 1, 'fixture'),
    (3001, 2, 2, 0, 'prior', 1, 'fixture'),
    (3002, 1, 1, 1, 'prior', 1, 'fixture'),
    (3002, 3, 2, 0, 'prior', 1, 'fixture'),
    (3003, 1, 1, 1, 'train', 1, 'fixture'),
    (3003, 2, 2, 1, 'train', 1, 'fixture'),
    (3003, 4, 3, 0, 'train', 1, 'fixture'),
    (4001, 3, 1, 0, 'prior', 1, 'fixture'),
    (4001, 5, 2, 0, 'prior', 1, 'fixture');

INSERT INTO raw.load_log (batch_num, operation, status, orders_loaded, order_products_loaded, deleted_orders, deleted_order_products, duration_seconds, started_at, finished_at)
VALUES
    (1, 'load_batch', 'success', 4, 9, 0, 0, 0.1, now(), now());
\endif