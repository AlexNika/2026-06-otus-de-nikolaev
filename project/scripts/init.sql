CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
-- Control schema for dbt run audit
CREATE SCHEMA IF NOT EXISTS control;

-- raw data layer
-- Справочники (статичные, загружаются один раз)
CREATE TABLE IF NOT EXISTS raw.aisles (
    aisle_id INTEGER PRIMARY KEY,
    aisle VARCHAR(255),
    _file_name VARCHAR(255),
    _load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.departments (
    department_id INTEGER PRIMARY KEY,
    department VARCHAR(255),
    _file_name VARCHAR(255),
    _load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id BIGINT PRIMARY KEY,
    product_name VARCHAR(255),
    aisle_id INTEGER,
    department_id INTEGER,
    _file_name VARCHAR(255),
    _load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Факты, инкрементальная загрузка по батчам (Заказы)
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id BIGINT,
    user_id BIGINT,
    eval_set VARCHAR(20),       -- prior, train, test
    order_number INTEGER,
    order_dow INTEGER,          -- Day of Week
    order_hour_of_day INTEGER,
    days_since_prior_order INTEGER,
    _batch_num INTEGER,
    _file_name VARCHAR(255),
    _load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Факты, инкрементальная загрузка по батчам (Состав заказа)
CREATE TABLE IF NOT EXISTS raw.order_products (
    order_id BIGINT,
    product_id BIGINT,
    add_to_cart_order INTEGER,
    reordered INTEGER,          -- 0 or 1
    _source VARCHAR(20),        -- prior / train (для lineage)
    _batch_num INTEGER,
    _file_name VARCHAR(255),
    _load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- КРИТИЧНО ВАЖНО: Индексы для идемпотентности (DELETE перед загрузкой)
CREATE INDEX IF NOT EXISTS idx_raw_orders_batch ON raw.orders (_batch_num);
CREATE INDEX IF NOT EXISTS idx_raw_order_products_batch ON raw.order_products (_batch_num);
CREATE INDEX IF NOT EXISTS idx_raw_orders_id ON raw.orders (order_id);
CREATE INDEX IF NOT EXISTS idx_raw_order_products_order_id ON raw.order_products (order_id);

-- Журнал загрузок: метрики каждого прогона DAG instacart_batch_load.
-- Пишется из Airflow, источником для dbt НЕ является.
CREATE TABLE IF NOT EXISTS raw.load_log (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_num INTEGER,                    -- NULL для operation = 'load_reference'
    operation VARCHAR(20) NOT NULL,       -- 'load_reference' | 'load_batch'
    status VARCHAR(20) NOT NULL,          -- 'success' | 'failed' | 'skipped'
    orders_loaded INTEGER,
    order_products_loaded INTEGER,
    deleted_orders INTEGER,               -- сколько строк удалил идемпотентный DELETE
    deleted_order_products INTEGER,
    duration_seconds NUMERIC(10, 3),      -- полное время задачи, включая S3 и pandas
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    error_message TEXT                    -- заполняется только при status = 'failed'
);

CREATE INDEX IF NOT EXISTS idx_raw_load_log_op_batch ON raw.load_log (operation, batch_num);

CREATE TABLE IF NOT EXISTS control.dbt_runs (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dag_id          TEXT NOT NULL,
    run_id          TEXT NOT NULL,
    logical_ts      TIMESTAMPTZ,
    batch_num       INTEGER,
    dbt_command     TEXT,
    status          TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    message         TEXT
);

CREATE INDEX IF NOT EXISTS idx_dbt_runs_dag_run ON control.dbt_runs (dag_id, run_id);
CREATE INDEX IF NOT EXISTS idx_dbt_runs_batch ON control.dbt_runs (batch_num);

-- Detail Data Store schema for dbt dds layer
CREATE SCHEMA IF NOT EXISTS dds;