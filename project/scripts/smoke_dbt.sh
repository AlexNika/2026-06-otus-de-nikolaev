#!/usr/bin/env bash
# Smoke-прогон dbt на маленьком куске данных (БД instacart_smoke, мини-фикстура).
# Точка входа для верификации любых правок SQL-моделей ДО полных прогонов.
# Запуск из project/:  bash scripts/smoke_dbt.sh
# Шаги: DDL + батч 0 -> source freshness (DQ-гейт) -> dbt build --full-refresh
# (чистое пересоздание) -> батч 1 -> dbt build (incremental delete+insert) ->
# dbt build --full-refresh tag:mart (пересоздание MV) -> проверка покрытия всех 4 сегментов
# -> персистенция DQ-результатов в control.dq_test_results + v_dq_summary (TODO 2.4)
# -> негативный тест freshness-гейта (протухший батч 0 не маскируется свежим батчом 1)
# -> негативный DQ-тест бизнес-правила days_since_prior_order (FAIL обязан персиститься).
# Пороги сегментации понижены smoke-vars, чтобы на 5 пользователях фикстуры
# покрыть все 4 сегмента (Champions/Loyal/Regular/Occasional / At Risk).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f infrastructure/docker-compose.yaml"
PSQL="$COMPOSE exec -T dwh-postgres psql -U instacart -v ON_ERROR_STOP=1 -v VERBOSITY=terse -q"
DBT="$COMPOSE exec -T -e INSTACART_DATASOURCE_DBNAME=instacart_smoke airflow-worker dbt"
DBT_DIRS="--project-dir /opt/dbt/instacart_dwh --profiles-dir /opt/dbt"
SMOKE_VARS='"cooccurrence_min_support": 2, "segment_champions_min_orders": 4, "segment_champions_min_reorder_rate": 0.5, "segment_loyal_min_orders": 3, "segment_loyal_min_reorder_rate": 0.4, "segment_regular_min_orders": 2'

# Smoke-БД создаём один раз; фикстура идемпотентна (DELETE + INSERT).
$COMPOSE exec -T dwh-postgres psql -U instacart -d postgres -tAc \
    "SELECT 1 FROM pg_database WHERE datname = 'instacart_smoke'" | grep -q 1 \
    || $COMPOSE exec -T dwh-postgres psql -U instacart -d postgres -c \
        "CREATE DATABASE instacart_smoke OWNER instacart"

$PSQL -d instacart_smoke < scripts/init.sql
$PSQL -d instacart_smoke -v load_batch1=false < tests/fixtures/seed_raw.sql
# DQ-гейт свежести raw побатчево (как в instacart_transform_v2): фикстура свежая (_load_dt = now()).
$DBT source freshness $DBT_DIRS --select source:raw --vars "{\"batch_num\": 0}"
$DBT build $DBT_DIRS --full-refresh --vars "{\"batch_num\": 0, $SMOKE_VARS}"

$PSQL -d instacart_smoke -v load_batch1=true < tests/fixtures/seed_raw.sql
$DBT build $DBT_DIRS --vars "{\"batch_num\": 1, $SMOKE_VARS}"

$DBT build $DBT_DIRS --full-refresh --select tag:mart --vars "{\"batch_num\": 1, $SMOKE_VARS}"

SEGMENTS=$($COMPOSE exec -T dwh-postgres psql -U instacart -d instacart_smoke -tAc \
    "SELECT count(DISTINCT user_segment) FROM mart.fct_user_segments" | tr -d '[:space:]')
[ "$SEGMENTS" = "4" ] || { echo "FAIL: ожидалось 4 сегмента, получено $SEGMENTS"; exit 1; }

# Персистенция DQ (TODO 2.4): результаты последнего dbt build (mart-тесты)
# сохраняются в control.dq_test_results продакшн-кодом _shared/dq.py.
# Hook строится из INSTACART_DATASOURCE_* (подменённая dbname=instacart_smoke)
# через env-connection AIRFLOW_CONN_DWH_POSTGRES; run_id фиксированный —
# повторные smoke-прогоны идемпотентны (DELETE + INSERT по dag_id/run_id).
# $1=dag_id $2=batch_num $3=дефолтный слой.
persist_dq_smoke() {
    $COMPOSE exec -T \
        -e INSTACART_DATASOURCE_DBNAME=instacart_smoke \
        -e PYTHONPATH=/opt/airflow/plugins \
        airflow-worker python -c "
import os
from urllib.parse import quote_plus
os.environ['AIRFLOW_CONN_DWH_POSTGRES'] = 'postgresql://{}:{}@dwh-postgres:5432/{}'.format(
    quote_plus(os.environ['INSTACART_DATASOURCE_USERNAME']),
    quote_plus(os.environ['INSTACART_DATASOURCE_PASSWORD']),
    os.environ['INSTACART_DATASOURCE_DBNAME'],
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from _shared.dq import persist_dq_results
n = persist_dq_results(PostgresHook(postgres_conn_id='dwh_postgres'), dag_id='$1', run_id='smoke_run', batch_num=$2, default_layer='$3')
assert n > 0, 'run_results.json не дал ни одной строки тестов'
print('persisted DQ rows:', n)
"
}

persist_dq_smoke smoke_dbt 1 mart
DQ_BAD=$($PSQL -d instacart_smoke -tAc \
    "SELECT count(*) FROM control.dq_test_results WHERE dag_id = 'smoke_dbt' AND status <> 'pass'" | tr -d '[:space:]')
[ "$DQ_BAD" = "0" ] || { echo "FAIL: в истории DQ есть не-pass строки ($DQ_BAD)"; exit 1; }
DQ_SUMMARY=$($PSQL -d instacart_smoke -tAc \
    "SELECT count(*) FROM control.v_dq_summary WHERE dag_id = 'smoke_dbt' AND pass_rate = 1" | tr -d '[:space:]')
[ "$DQ_SUMMARY" -gt 0 ] || { echo "FAIL: control.v_dq_summary без строк с pass_rate = 1"; exit 1; }

# Негативный тест freshness-гейта (побатчевая семантика): протухший батч 0
# (>48 ч) обязан блокироваться, даже если батч 1 свежий — свежий батч
# не маскирует протухший; батч 1 при этом остаётся свежим.
$PSQL -d instacart_smoke -c "UPDATE raw.orders SET _load_dt = now() - interval '60 hours' WHERE _batch_num = 0; UPDATE raw.order_products SET _load_dt = now() - interval '60 hours' WHERE _batch_num = 0;"
if $DBT source freshness $DBT_DIRS --select source:raw --vars "{\"batch_num\": 0}" >/dev/null 2>&1; then
    echo "FAIL: freshness-гейт пропустил протухший батч 0"; exit 1
fi
# Батч 1 обязан остаться свежим; при падении показываем вывод dbt
# (под >/dev/null set -e скрыл бы причину ошибки).
if ! freshness_out=$($DBT source freshness $DBT_DIRS --select source:raw --vars "{\"batch_num\": 1}" 2>&1); then
    echo "$freshness_out"
    echo "FAIL: freshness батча 1 упал на свежей фикстуре"; exit 1
fi
# Возвращаем свежесть фикстуры (при следующем прогоне она пересоздаётся заново).
$PSQL -d instacart_smoke -c "UPDATE raw.orders SET _load_dt = now() WHERE _batch_num = 0; UPDATE raw.order_products SET _load_dt = now() WHERE _batch_num = 0;"

# Негативный DQ-тест (TODO 2.3/2.4): нарушение бизнес-правила
# days_since_prior_order (order_number > 1 с NULL) обязано пойматься
# сингулярным тестом, а его FAIL — персиститься в control.dq_test_results
# (exit 1 dbt не мешает записи истории) и попасть в v_dq_latest_failures.
$PSQL -d instacart_smoke -c "INSERT INTO raw.orders (order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day, days_since_prior_order, _batch_num, _file_name) VALUES (9999, 30, 'prior', 2, 0, 10, NULL, 0, 'fixture')"
if $DBT test $DBT_DIRS --select assert_orders_days_since_prior_valid --vars '{"batch_num": 0}' >/dev/null 2>&1; then
    echo "FAIL: assert_orders_days_since_prior_valid пропустил нарушение бизнес-правила"; exit 1
fi
persist_dq_smoke smoke_dbt_negative 0 raw
# Cleanup сразу после персистенции и ДО assert-ов: при падении проверок
# фикстура не остаётся с нарушением (удобно для ручной отладки smoke-БД).
$PSQL -d instacart_smoke -c "DELETE FROM raw.orders WHERE order_id = 9999"
DQ_FAIL=$($PSQL -d instacart_smoke -tAc \
    "SELECT count(*) FROM control.dq_test_results WHERE dag_id = 'smoke_dbt_negative' AND status = 'fail' AND failures >= 1" | tr -d '[:space:]')
[ "$DQ_FAIL" = "1" ] || { echo "FAIL: FAIL теста не персистился (fail-строк: $DQ_FAIL)"; exit 1; }
DQ_LATEST=$($PSQL -d instacart_smoke -tAc \
    "SELECT count(*) FROM control.v_dq_latest_failures WHERE dag_id = 'smoke_dbt_negative'" | tr -d '[:space:]')
[ "$DQ_LATEST" -ge 1 ] || { echo "FAIL: control.v_dq_latest_failures не показывает последнюю ошибку"; exit 1; }

echo "SMOKE OK: пересоздание, incremental батча 1, full-refresh mart, 4 сегмента, freshness-гейт, персистенция DQ и негативный бизнес-тест прошли на мини-фикстуре"