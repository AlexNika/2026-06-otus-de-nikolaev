#!/usr/bin/env bash
# Управляемая демонстрация SCD Type 2 в dds.dim_users (TODO 2.6, notes.md#N9).
# Запуск из project/:  bash scripts/demo_scd2.sh [--drop]
# Инструкция для защиты: docs/scd2_demo.md.
#
# Почему нужно демо: из-за партиционирования user_id % 30 все заказы пользователя
# приходят в одном батче, и в рабочем прогоне у каждого пользователя ровно одна
# актуальная версия (0 закрытых). Демо воспроизводит единственный легитимный
# сценарий многоверсионности при этом инварианте — ПОВТОРНУЮ доставку батча 0
# с «опоздавшим» заказом (идемпотентный DELETE + INSERT, как в batch_load DAG).
#
# Этапы (БД instacart_scd2_demo, фикстура tests/fixtures/seed_scd2_demo.sql):
#   1. Первая доставка батча 0 -> dbt build --full-refresh staging dds:
#      у пользователя 30 одна текущая версия v1 (3 заказа).
#   2. Перезагрузка батча 0 + заказ 1004 -> dbt build (incremental):
#      v1 закрывается (valid_to = 2026-01-15, current_flag = false),
#      открывается v2 (4 заказа); пользователь 60 не меняется — версия одна.
#   3. Повторный прогон без изменения данных -> новых версий нет (идемпотентность).
#   4. mart.dim_users (view поверх current_flag = true) — ровно 1 строка на пользователя.
# Все SCD2-инварианты проверяются dbt-тестами dds на каждом этапе + assert-ами ниже.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f infrastructure/docker-compose.yaml"
PSQL="$COMPOSE exec -T dwh-postgres psql -U instacart -d instacart_scd2_demo -v ON_ERROR_STOP=1 -v VERBOSITY=terse -q"
DBT="$COMPOSE exec -T -e INSTACART_DATASOURCE_DBNAME=instacart_scd2_demo airflow-worker dbt"
DBT_DIRS="--project-dir /opt/dbt/instacart_dwh --profiles-dir /opt/dbt"
# Якорь дат фиксируется явно: assert-ы демо привязаны к конкретным датам.
VARS='{"batch_num": 0, "order_anchor_date": "2026-01-15"}'
# Селектор как в dds-DAG: кросс-слойные mart-тесты исключены до сборки витрин.
BUILD_SELECTOR=(--select staging dds --exclude tag:mart)

assert_eq() { # $1=ожидаемое $2=фактическое $3=описание проверки
    [ "$1" = "$2" ] || { echo "FAIL: $3 (ожидалось '$1', получено '$2')"; exit 1; }
}
q() { $PSQL -tAc "$1" | tr -d '[:space:]'; }
show_versions() {
    $PSQL -c "SELECT user_id, left(user_sk, 8) AS user_sk, valid_from, valid_to, current_flag, total_orders, total_order_items FROM dds.dim_users ORDER BY user_id, valid_from"
}

# Демо-БД создаём один раз; фикстура и --full-refresh делают прогон идемпотентным.
$COMPOSE exec -T dwh-postgres psql -U instacart -d postgres -tAc \
    "SELECT 1 FROM pg_database WHERE datname = 'instacart_scd2_demo'" | grep -q 1 \
    || $COMPOSE exec -T dwh-postgres psql -U instacart -d postgres -c \
        "CREATE DATABASE instacart_scd2_demo OWNER instacart"
$PSQL < scripts/init.sql

echo ""
echo "=== Этап 1: первая доставка батча 0 (пользователь 30: 3 заказа, пользователь 60: 2 заказа) ==="
$PSQL -v load_extra_order=false < tests/fixtures/seed_scd2_demo.sql
$DBT build $DBT_DIRS --full-refresh "${BUILD_SELECTOR[@]}" --vars "$VARS"
show_versions
assert_eq 1 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 30")" "этап 1: у пользователя 30 одна версия"
assert_eq 1 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 30 AND current_flag AND valid_to IS NULL AND total_orders = 3 AND valid_from = '2025-12-25'")" "этап 1: v1 текущая, 3 заказа, valid_from 2025-12-25"
assert_eq 1 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 60")" "этап 1: у пользователя 60 одна версия"

echo ""
echo "=== Этап 2: перезагрузка батча 0 с «опоздавшим» заказом 1004 (incremental SCD2) ==="
$PSQL -v load_extra_order=true < tests/fixtures/seed_scd2_demo.sql
$DBT build $DBT_DIRS "${BUILD_SELECTOR[@]}" --vars "$VARS"
show_versions
assert_eq 2 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 30")" "этап 2: у пользователя 30 две версии"
assert_eq 1 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 30 AND NOT current_flag AND valid_to = '2026-01-15' AND total_orders = 3 AND valid_from = '2025-12-25'")" "этап 2: v1 закрыта (valid_to 2026-01-15, агрегаты сохранены)"
assert_eq 1 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 30 AND current_flag AND valid_to IS NULL AND total_orders = 4 AND total_order_items = 8 AND valid_from = '2026-01-15'")" "этап 2: v2 текущая (4 заказа, 8 позиций)"
assert_eq 1 "$(q "SELECT count(*) FROM dds.dim_users WHERE user_id = 60 AND current_flag AND total_orders = 2")" "этап 2: пользователь 60 не изменился — новых версий нет"
assert_eq 0 "$(q "SELECT count(*) FROM dds.dim_users a JOIN dds.dim_users b ON a.user_id = b.user_id AND a.user_sk < b.user_sk WHERE a.current_flag AND b.current_flag")" "этап 2: ровно одна текущая версия на пользователя"

echo ""
echo "=== Этап 3: повторный прогон без изменения данных (идемпотентность SCD2) ==="
$DBT build $DBT_DIRS "${BUILD_SELECTOR[@]}" --vars "$VARS"
assert_eq 3 "$(q "SELECT count(*) FROM dds.dim_users")" "этап 3: число версий не изменилось (3 строки)"

echo ""
echo "=== Этап 4: mart.dim_users (view current_flag = true) — BI видит только актуальные версии ==="
$DBT run $DBT_DIRS --select dim_users_current --vars "$VARS"
$PSQL -c "SELECT user_id, total_orders, total_order_items FROM mart.dim_users ORDER BY user_id"
assert_eq 2 "$(q "SELECT count(*) FROM mart.dim_users")" "этап 4: в mart.dim_users по одной строке на пользователя"
assert_eq 4 "$(q "SELECT total_orders FROM mart.dim_users WHERE user_id = 30")" "этап 4: mart.dim_users показывает актуальные агрегаты (4 заказа)"

echo ""
echo "SCD2 DEMO OK: закрытие версии, открытие новой, контроль неизменённого пользователя и идемпотентность подтверждены"
if [ "${1:-}" = "--drop" ]; then
    $COMPOSE exec -T dwh-postgres psql -U instacart -d postgres -c \
        "DROP DATABASE IF EXISTS instacart_scd2_demo WITH (FORCE)"
    echo "Демо-БД instacart_scd2_demo удалена (--drop)"
else
    echo "Демо-БД instacart_scd2_demo оставлена для инспекции:"
    echo "  docker exec -it dwh-postgres psql -U instacart -d instacart_scd2_demo"
    echo "  SELECT * FROM dds.dim_users ORDER BY user_id, valid_from;"
    echo "Удалить после показа: bash scripts/demo_scd2.sh --drop (полный цикл + DROP)"
fi