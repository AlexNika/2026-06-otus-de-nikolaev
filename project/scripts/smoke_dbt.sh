#!/usr/bin/env bash
# Smoke-прогон dbt на маленьком куске данных (БД instacart_smoke, мини-фикстура).
# Точка входа для верификации любых правок SQL-моделей ДО полных прогонов.
# Запуск из project/:  bash scripts/smoke_dbt.sh
# Шаги: DDL + батч 0 -> dbt build (первый прогон) -> батч 1 -> dbt build
# (incremental delete+insert) -> dbt build --full-refresh tag:mart (пересоздание MV).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

PSQL="docker exec -i dwh-postgres psql -U instacart -v ON_ERROR_STOP=1 -v VERBOSITY=terse -q"
DBT="docker exec -i -e INSTACART_DATASOURCE_DBNAME=instacart_smoke instacart-dwh-airflow-worker-1 dbt"
DBT_DIRS="--project-dir /opt/dbt/instacart_dwh --profiles-dir /opt/dbt"

# Smoke-БД создаём один раз; фикстура идемпотентна (DELETE + INSERT).
docker exec dwh-postgres psql -U instacart -d postgres -tAc \
    "SELECT 1 FROM pg_database WHERE datname = 'instacart_smoke'" | grep -q 1 \
    || docker exec dwh-postgres psql -U instacart -d postgres -c \
        "CREATE DATABASE instacart_smoke OWNER instacart"

$PSQL -d instacart_smoke < scripts/init.sql
$PSQL -d instacart_smoke -v load_batch1=false < tests/fixtures/seed_raw.sql
$DBT build $DBT_DIRS --vars '{"batch_num": 0, "cooccurrence_min_support": 2}'

$PSQL -d instacart_smoke -v load_batch1=true < tests/fixtures/seed_raw.sql
$DBT build $DBT_DIRS --vars '{"batch_num": 1, "cooccurrence_min_support": 2}'

$DBT build $DBT_DIRS --full-refresh --select tag:mart --vars '{"batch_num": 1, "cooccurrence_min_support": 2}'

echo "SMOKE OK: первый прогон, incremental батча 1 и full-refresh mart прошли на мини-фикстуре"