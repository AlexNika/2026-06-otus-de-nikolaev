#!/usr/bin/env bash
# Интеграционный smoke-тест DWH + dbt для GitHub Actions (TODO 5.2).
# В отличие от scripts/smoke_dbt.sh (локальный стенд через docker compose exec),
# работает напрямую с PostgreSQL по env PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE
# (в CI — services: postgres:16) и dbt из PATH (pip install dbt-core/dbt-postgres).
#
# ВАЖНО: dbt/profiles.yml использует host dwh-postgres — в CI job добавляется
# alias `127.0.0.1 dwh-postgres` в /etc/hosts (порт 5432 проброшен сервиса).
#
# Шаги: DDL + батч 0 -> freshness-гейт -> dbt build --full-refresh ->
# батч 1 -> incremental build -> full-refresh mart -> покрытие 4 сегментов ->
# SCD2: «опоздавший» заказ батча 0 -> incremental build -> проверка версий dim_users.
# Пороги сегментации понижены smoke-vars (как в smoke_dbt.sh), чтобы на
# 5 пользователях фикстуры покрыть все 4 сегмента.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${PGHOST:=localhost}" "${PGPORT:=5432}" "${PGUSER:=instacart}" "${PGDATABASE:=instacart}"
export PGHOST PGPORT PGUSER PGDATABASE
PSQL="psql -X -v ON_ERROR_STOP=1 -v VERBOSITY=terse -q"
# CI_DBT_PROFILES_DIR — override для локальной отладки против проброшенного порта
# (в CI используется штатный dbt/profiles.yml + hosts-alias).
DBT_DIRS="--project-dir dbt/instacart_dwh --profiles-dir ${CI_DBT_PROFILES_DIR:-dbt}"
# order_anchor_date фиксируется явно (как в demo_scd2.sh): assert-ы SCD2
# завязаны на якорь 2026-01-15 и не должны зависеть от дефолта dbt_project.yml.
SMOKE_VARS='"order_anchor_date": "2026-01-15", "cooccurrence_min_support": 2, "segment_champions_min_orders": 4, "segment_champions_min_reorder_rate": 0.5, "segment_loyal_min_orders": 3, "segment_loyal_min_reorder_rate": 0.4, "segment_regular_min_orders": 2'

fail() { echo "FAIL: $1"; exit 1; }

# 0. Пакеты dbt (dbt_utils) — самодостаточность скрипта в чистом CI-окружении.
dbt deps $DBT_DIRS

# 1. DDL и батч 0 (фикстура идемпотентна).
$PSQL -d "$PGDATABASE" -f scripts/init.sql
$PSQL -d "$PGDATABASE" -v load_batch1=false -f tests/fixtures/seed_raw.sql

# 2. DQ-гейт свежести raw побатчево (как в instacart_transform_v2).
dbt source freshness $DBT_DIRS --select source:raw --vars '{"batch_num": 0}'

# 3. Первый прогон: чистое пересоздание всех слоёв + все тесты.
dbt build $DBT_DIRS --full-refresh --vars "{\"batch_num\": 0, $SMOKE_VARS}"

# 4. Второй батч: incremental delete+insert (dds/mart) + тесты.
$PSQL -d "$PGDATABASE" -v load_batch1=true -f tests/fixtures/seed_raw.sql
dbt build $DBT_DIRS --vars "{\"batch_num\": 1, $SMOKE_VARS}"

# 5. Full-refresh mart: пересоздание MV новым SQL (контракт materialized_view).
dbt build $DBT_DIRS --full-refresh --select tag:mart --vars "{\"batch_num\": 1, $SMOKE_VARS}"

SEGMENTS=$($PSQL -d "$PGDATABASE" -tAc "SELECT count(DISTINCT user_segment) FROM mart.fct_user_segments" | tr -d '[:space:]')
[ "$SEGMENTS" = "4" ] || fail "ожидалось 4 сегмента, получено $SEGMENTS"

# 6. SCD2: повторная доставка батча 0 с «опоздавшим» заказом пользователя 30.
$PSQL -d "$PGDATABASE" -f tests/fixtures/seed_scd2_update.sql
dbt build $DBT_DIRS --vars "{\"batch_num\": 0, $SMOKE_VARS}"

# v1 закрыта (valid_to = якорь, агрегаты сохранены), v2 текущая.
V30=$($PSQL -d "$PGDATABASE" -tAc "SELECT count(*) FROM dds.dim_users WHERE user_id = 30" | tr -d '[:space:]')
[ "$V30" = "2" ] || fail "SCD2: у пользователя 30 ожидалось 2 версии, получено $V30"
CLOSED=$($PSQL -d "$PGDATABASE" -tAc \
    "SELECT count(*) FROM dds.dim_users WHERE user_id = 30 AND current_flag = false AND valid_to = DATE '2026-01-15' AND total_orders = 4 AND total_order_items = 10" | tr -d '[:space:]')
[ "$CLOSED" = "1" ] || fail "SCD2: закрытая v1 (valid_to=2026-01-15, total_orders=4, total_order_items=10) не найдена"
CURRENT=$($PSQL -d "$PGDATABASE" -tAc \
    "SELECT count(*) FROM dds.dim_users WHERE user_id = 30 AND current_flag = true AND valid_to IS NULL AND valid_from = DATE '2026-01-15' AND total_orders = 5 AND total_order_items = 12" | tr -d '[:space:]')
[ "$CURRENT" = "1" ] || fail "SCD2: текущая v2 (valid_from=2026-01-15, total_orders=5, total_order_items=12) не найдена"

# Идемпотентность SCD2: повторный прогон dim_users без изменений в данных
# не создаёт v3 (как этап 3 в scripts/demo_scd2.sh).
dbt run $DBT_DIRS --select dim_users --vars "{\"batch_num\": 0, $SMOKE_VARS}"
V30_AGAIN=$($PSQL -d "$PGDATABASE" -tAc "SELECT count(*) FROM dds.dim_users WHERE user_id = 30" | tr -d '[:space:]')
[ "$V30_AGAIN" = "2" ] || fail "SCD2: повторный прогон создал лишние версии (получено $V30_AGAIN, ожидалось 2)"

# Контроль: неизменившийся пользователь 60 — одна версия; BI видит 1 строку на пользователя.
V60=$($PSQL -d "$PGDATABASE" -tAc "SELECT count(*) FROM dds.dim_users WHERE user_id = 60" | tr -d '[:space:]')
[ "$V60" = "1" ] || fail "SCD2: у пользователя 60 ожидалась 1 версия, получено $V60"
BI_DUP=$($PSQL -d "$PGDATABASE" -tAc \
    "SELECT count(*) FROM (SELECT user_id FROM mart.dim_users GROUP BY user_id HAVING count(*) > 1) d" | tr -d '[:space:]')
[ "$BI_DUP" = "0" ] || fail "mart.dim_users (current-view) содержит дубли пользователей"
BI30=$($PSQL -d "$PGDATABASE" -tAc "SELECT total_orders FROM mart.dim_users WHERE user_id = 30" | tr -d '[:space:]')
[ "$BI30" = "5" ] || fail "mart.dim_users: у пользователя 30 ожидалось total_orders=5, получено $BI30"

echo "CI SMOKE OK: DDL, freshness-гейт, full-refresh, incremental батча 1, full-refresh mart, 4 сегмента, SCD2 (закрытие v1 + текущая v2) и идемпотентность повторного прогона dim_users прошли на мини-фикстуре"