#!/usr/bin/env bash
# Финальный полный прогон всех 30 батчей (batch_00..batch_29) на рабочем стенде.
# Запуск из project/:  bash scripts/run_full_pipeline.sh
# Контур: для каждого батча N – instacart_orchestrator_v2 со start_from=batch_load
# (batch_load -> transform -> dds -> marts; per-batch marts без tag:mv_heavy),
# затем финальный instacart_marts_transform_v2 с {"full_refresh": true}
# (REFRESH всех MV, включая тяжёлые tag:mv_heavy, и полный mart-набор тестов).
# Идемпотентность: batch_load – DELETE+COPY по _batch_num в одной транзакции,
# dds/mart incremental – delete+insert по батчу; повторный прогон безопасен.
# Требования: запущенный стек (docker compose up -d), все 5 DAG-ов не на паузе,
# справочники и батчи залиты в MinIO (python -m data.data_preparation).
# Метрики прогонов: raw.load_log, control.dbt_runs, control.dq_test_results.
# Переопределения через env: PROJECT_DIR (корень project/, если скрипт запущен
# не из репозитория), NUM_BATCHES, START_BATCH (продолжение оборванного прогона
# с батча N вместо 0), POLL_SECONDS, RUN_TIMEOUT_SECONDS, RUN_PREFIX.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "${PROJECT_DIR:-$(dirname "$0")/..}"

COMPOSE="docker compose -f infrastructure/docker-compose.yaml"
NUM_BATCHES="${NUM_BATCHES:-30}"
START_BATCH="${START_BATCH:-0}"
POLL_SECONDS="${POLL_SECONDS:-20}"
RUN_TIMEOUT_SECONDS="${RUN_TIMEOUT_SECONDS:-7200}"
RUN_PREFIX="${RUN_PREFIX:-final_full_$(date -u +%Y%m%dT%H%M%SZ)}"

log() { echo "[$(date -u +%FT%TZ)] $*"; }

airflow_cli() { $COMPOSE exec -T airflow-worker airflow "$@"; }

# Состояние DagRun по run_id через CLI внутри worker-контейнера: CLI Airflow 3
# читает metadata DB напрямую (изоляция через Task Execution API касается
# task-процессов, не CLI). Разовый сбой CLI/парсинга JSON не должен ронять
# многочасовой цикл: 3 попытки внутри python, затем sentinel cli_error.
# Окно -s у list-runs не используем: оно фильтрует по logical_date, который
# у manual/triggered прогонов пуст – окно скрыло бы все наши run_id.
run_state() { # $1=dag_id $2=run_id
    # || echo cli_error: разовый сбой самого docker compose exec (не только
    # python внутри контейнера) тоже попадает в retry-механизм, а не роняет цикл
    $COMPOSE exec -T airflow-worker python - "$1" "$2" <<'PY' || echo cli_error
import json, subprocess, sys, time
dag_id, run_id = sys.argv[1:3]
for attempt in range(3):
    try:
        out = subprocess.run(
            ['airflow', 'dags', 'list-runs', dag_id, '--no-backfill', '-o', 'json'],
            capture_output=True, text=True, check=True,
        ).stdout
        runs = json.loads(out)
        print(next((r['state'] for r in runs if r['run_id'] == run_id), 'missing'))
        break
    except Exception as e:  # транзиентный сбой CLI/API/парсинга
        if attempt == 2:
            print('cli_error')
            print(f'list-runs failed: {e}', file=sys.stderr)
        else:
            time.sleep(5)
PY
}

trigger_and_wait() { # $1=dag_id $2=run_id $3=conf JSON
    log "TRIGGER $1 run_id=$2 conf=$3"
    airflow_cli dags trigger "$1" -r "$2" -c "$3" >/dev/null
    local deadline=$((SECONDS + RUN_TIMEOUT_SECONDS)) state prev='' errors=0
    while true; do
        state=$(run_state "$1" "$2")
        if [ "$state" != "$prev" ]; then
            log "state=$state $1 run_id=$2"
            prev="$state"
        fi
        case "$state" in
            success) log "SUCCESS $1 run_id=$2"; return 0 ;;
            failed)  log "FAILED $1 run_id=$2 (дальнейшие этапы не запускаются)"; return 1 ;;
            cli_error)
                errors=$((errors + 1))
                if (( errors >= 3 )); then
                    log "FAIL: 3 подряд сбоя CLI list-runs для $1 run_id=$2 – прерываем цикл"
                    return 1
                fi
                log "WARN: транзиентный сбой CLI ($errors/3), повтор через 10 с"
                sleep 10
                continue
                ;;
        esac
        errors=0
        if (( SECONDS >= deadline )); then
            log "TIMEOUT ${RUN_TIMEOUT_SECONDS}s: $1 run_id=$2 state=$state"
            log "ВНИМАНИЕ: обрыв ожидания НЕ останавливает дочерний DagRun –"
            log "перед повтором дождитесь его завершения (max_active_runs=1)."
            return 1
        fi
        sleep "$POLL_SECONDS"
    done
}

# Fail-fast: все DAG-и цепочки должны существовать и быть активными (не на паузе).
NOT_READY=$($COMPOSE exec -T airflow-worker python - <<'PY'
import json, subprocess
out = subprocess.run(
    ['airflow', 'dags', 'list', '-o', 'json'],
    capture_output=True, text=True, check=True,
).stdout
need = {
    'instacart_batch_load_v2', 'instacart_transform_v2',
    'instacart_dds_transform_v2', 'instacart_marts_transform_v2',
    'instacart_orchestrator_v2',
}
# CLI Airflow 3 отдаёт is_paused строкой ("True"/"False") – нормализуем.
dags = {d['dag_id']: str(d['is_paused']).lower() == 'true' for d in json.loads(out)}
print(','.join(sorted((need - dags.keys()) | {d for d in need & dags.keys() if dags[d]})))
PY
)
[ -z "$NOT_READY" ] || { echo "FAIL: DAG-и отсутствуют или на паузе: $NOT_READY"; exit 1; }

if (( START_BATCH < 0 || START_BATCH >= NUM_BATCHES )); then
    echo "FAIL: START_BATCH=$START_BATCH вне диапазона 0..$((NUM_BATCHES - 1))"
    exit 1
fi
if (( START_BATCH > 0 )); then
    log "RESUME: продолжение прогона с батча $START_BATCH (prefix=${RUN_PREFIX})"
fi

for ((N = START_BATCH; N < NUM_BATCHES; N++)); do
    trigger_and_wait instacart_orchestrator_v2 \
        "${RUN_PREFIX}_batch_$(printf '%02d' "$N")" \
        "{\"batch_num\": $N, \"start_from\": \"batch_load\"}"
done

# Финальная пересборка всех витрин (включая tag:mv_heavy) на полном датасете.
trigger_and_wait instacart_marts_transform_v2 \
    "${RUN_PREFIX}_marts_full_refresh" \
    "{\"batch_num\": $((NUM_BATCHES - 1)), \"full_refresh\": true}"

log "FULL PIPELINE OK: batches ${START_BATCH}..$((NUM_BATCHES - 1)) + final marts full_refresh (prefix=${RUN_PREFIX})"
