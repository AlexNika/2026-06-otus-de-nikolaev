#!/usr/bin/env bash
# Smoke-прогон dbt на маленьком куске данных (БД instacart_smoke, мини-фикстура).
# Точка входа для верификации любых правок SQL-моделей ДО полных прогонов.
# Запуск из project/:  bash scripts/smoke_dbt.sh
# Шаги: DDL + батч 0 -> source freshness (DQ-гейт) -> dbt build --full-refresh
# (чистое пересоздание) -> батч 1 -> dbt build (incremental delete+insert) ->
# dbt build --full-refresh tag:mart (пересоздание MV) -> проверка покрытия всех 4 сегментов.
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
# DQ-гейт свежести raw (как в instacart_transform_v2): фикстура свежая (_load_dt = now()).
$DBT source freshness $DBT_DIRS --select source:raw --vars "{\"batch_num\": 0}"
$DBT build $DBT_DIRS --full-refresh --vars "{\"batch_num\": 0, $SMOKE_VARS}"

$PSQL -d instacart_smoke -v load_batch1=true < tests/fixtures/seed_raw.sql
$DBT build $DBT_DIRS --vars "{\"batch_num\": 1, $SMOKE_VARS}"

$DBT build $DBT_DIRS --full-refresh --select tag:mart --vars "{\"batch_num\": 1, $SMOKE_VARS}"

SEGMENTS=$($COMPOSE exec -T dwh-postgres psql -U instacart -d instacart_smoke -tAc \
    "SELECT count(DISTINCT user_segment) FROM mart.fct_user_segments" | tr -d '[:space:]')
[ "$SEGMENTS" = "4" ] || { echo "FAIL: ожидалось 4 сегмента, получено $SEGMENTS"; exit 1; }

echo "SMOKE OK: пересоздание, incremental батча 1, full-refresh mart и 4 сегмента прошли на мини-фикстуре"