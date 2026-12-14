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

-- История результатов DQ-тестов (TODO 2.4): по одному ряду на каждый dbt-тест
-- каждого прогона. Пишется из _shared/dq.py парсингом target/run_results.json
-- после dbt test (идемпотентно: DELETE по (dag_id, run_id) + INSERT в одной
-- транзакции — ретрай задачи не плодит дубликаты).
-- layer: raw (source-тесты) | staging | dds | mart — классификация по тегам
-- теста / схеме привязанной модели; model_name NULL у кросс-слойных тестов.
CREATE TABLE IF NOT EXISTS control.dq_test_results (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dag_id             TEXT NOT NULL,
    run_id             TEXT NOT NULL,
    batch_num          INTEGER,
    layer              TEXT NOT NULL,
    test_name          TEXT NOT NULL,
    model_name         TEXT,
    status             TEXT NOT NULL CHECK (status IN ('pass', 'fail', 'warn', 'error', 'skipped')),
    failures           INTEGER,               -- число проваленных строк: fail/warn — count, pass — 0, error/skipped — NULL
    execution_time_sec NUMERIC(10, 3),
    checked_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dq_test_results_dag_run ON control.dq_test_results (dag_id, run_id);
CREATE INDEX IF NOT EXISTS idx_dq_test_results_layer_checked ON control.dq_test_results (layer, checked_at);
-- Под ORDER BY dag_id, checked_at DESC, id DESC в control.v_dq_latest_failures.
CREATE INDEX IF NOT EXISTS idx_dq_test_results_dag_checked ON control.dq_test_results (dag_id, checked_at DESC, id DESC);

-- Витрина качества данных для Grafana / технического экрана DataLens:
-- pass rate по слоям и история прогонов (зерно: прогон DAG × слой).
CREATE OR REPLACE VIEW control.v_dq_summary AS
SELECT
    dag_id,
    run_id,
    batch_num,
    layer,
    count(*)                                        AS tests_total,
    count(*) FILTER (WHERE status = 'pass')         AS tests_passed,
    count(*) FILTER (WHERE status = 'fail')         AS tests_failed,
    count(*) FILTER (WHERE status = 'warn')         AS tests_warned,
    count(*) FILTER (WHERE status = 'error')        AS tests_error,
    count(*) FILTER (WHERE status = 'skipped')      AS tests_skipped,
    round(
        count(*) FILTER (WHERE status = 'pass')::numeric / nullif(count(*), 0),
        4
    )                                               AS pass_rate,
    min(checked_at)                                 AS first_checked_at,
    max(checked_at)                                 AS last_checked_at
FROM control.dq_test_results
GROUP BY dag_id, run_id, batch_num, layer;

-- Последние ошибки: fail/warn/error-строки самого свежего прогона каждого DAG.
CREATE OR REPLACE VIEW control.v_dq_latest_failures AS
WITH latest_run AS (
    SELECT DISTINCT ON (dag_id)
        dag_id,
        run_id
    FROM control.dq_test_results
    ORDER BY dag_id, checked_at DESC, id DESC
)
SELECT
    d.dag_id,
    d.run_id,
    d.batch_num,
    d.layer,
    d.test_name,
    d.model_name,
    d.status,
    d.failures,
    d.execution_time_sec,
    d.checked_at
FROM control.dq_test_results d
JOIN latest_run l
    ON d.dag_id = l.dag_id
   AND d.run_id = l.run_id
WHERE d.status IN ('fail', 'warn', 'error');

-- Detail Data Store schema for dbt dds layer
CREATE SCHEMA IF NOT EXISTS dds;

-- Read-only пользователь для DataLens (TODO 4.2): BI ходит в DWH только под
-- datalens_ro, без прав на запись и без доступа к raw/staging/dds.
-- Пароль — демо-стендовый (как AUTH_ADMIN_PASSWORD и ключи vendored-compose);
-- для боевого стенда ротация: ALTER ROLE datalens_ro PASSWORD '...'.
-- Идемпотентно: существующий пароль не перезаписывается.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'datalens_ro') THEN
        CREATE ROLE datalens_ro LOGIN PASSWORD 'datalens_ro_secret';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA mart TO datalens_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO datalens_ro;
-- dbt создаёт витрины под пользователем instacart (dbt/profiles.yml);
-- default privileges покрывает будущие таблицы/MV (в т.ч. после full-refresh
-- с rename-танцем __dbt_backup) — GRANT выше закрывает только существующие.
-- FOR ROLE instacart явно привязывает правило к владельцу объектов dbt
-- (= INSTACART_DATASOURCE_USERNAME), а не к CURRENT_USER запуска init.sql:
-- при накатке под postgres/другим админом правило всё равно сработает для dbt.
ALTER DEFAULT PRIVILEGES FOR ROLE instacart IN SCHEMA mart GRANT SELECT ON TABLES TO datalens_ro;

-- Опционально: агрегированная история DQ для технического экрана DataLens
-- (только view, без доступа к control.dq_test_results и прочим таблицам).
GRANT USAGE ON SCHEMA control TO datalens_ro;
GRANT SELECT ON control.v_dq_summary, control.v_dq_latest_failures TO datalens_ro;