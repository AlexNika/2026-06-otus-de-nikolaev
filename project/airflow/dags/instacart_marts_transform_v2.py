"""
DAG: instacart_marts_transform_v2
=================================
Клон `instacart_marts_transform` с исправлением дефектов (B11, B13, B14, B15).
Состав задач, граф, params, селекторы и SQL контрактных проверок идентичны
оригиналу; отличия:

- B11: собственный таймаут dbt `DBT_MARTS_TIMEOUT_SECONDS`
  (приоритет: DBT_MARTS_TIMEOUT_SECONDS → DBT_TIMEOUT_SECONDS → 7200).
  Mart-тесты идут по `fct_order_items_enriched` (~33.8M строк) и на порядок
  тяжелее staging/dds (~2 минуты), которым достаточно общих 3600s;
- B13: в аудит-строку `dbt_command` попадают ФАКТИЧЕСКИЕ команды задач
  run_dbt_marts / run_dbt_marts_tests из их XCom (с --project-dir,
  --profiles-dir, --threads); реконструкция строки — только если задача
  не оставила XCom;
- B14: разрешение аудит-параметров (batch_num / cooccurrence_min_support /
  full_refresh) вынесено в единственный хелпер `_resolve_audit_params`,
  мёртвая ветка повторной проверки `full_refresh is None` удалена;
- B15: `_dbt_vars` доверяет контракту check_marts_contract как единственному
  артефакту валидации и не приводит cooccurrence_min_support повторно.

Общие хелперы (конфиг, контракт, dbt, аудит) вынесены в пакет
`airflow/plugins/_shared`; в файле остаётся только mart-специфичная логика (селекторы, B11, B13, B14,
B15). Импорты соседних DAG-файлов не используются.

Назначение:
Построение/обновление mart-слоя после успешного DDS-прогона:
- инкрементальные mart-факты обрабатывают батч через var('batch_num');
- материализованные представления обновляются механизмом dbt-postgres
  (обычный прогон делает REFRESH существующих MV; --full-refresh нужен
  только после правки SQL витрины);
- тесты качества для слоя mart;
- аудит результата в control.dbt_runs.

Контракт с upstream:
Один из DAG-ов сборки DDS (список — env `MARTS_UPSTREAM_DAG_IDS`)
должен успешно завершить обработку батча. Переменная ОБЯЗАТЕЛЬНАЯ:
дефолта в коде НЕТ намеренно — переименование upstream-DAG не должно
требовать правки этого файла. Пусто/не задано → понятная ошибка в рантайме
задачи check_marts_contract.

Логика:
1. Читает params.batch_num или Variable `instacart_last_batch`.
2. Проверяет успешную загрузку батча в raw.load_log.
3. Проверяет успешный прогон upstream DDS в control.dbt_runs.
4. Проверяет данные по батчу в dds.fct_orders / dds.fct_order_items.
5. Проверяет, что измерения не пусты.
6. Запускает:
   Обычный прогон:
       dbt run  --select tag:mart --vars '{"batch_num": N}'
       dbt test --select tag:mart --vars '{"batch_num": N}'
   Если задан full_refresh=true:
       dbt run --full-refresh --select <DBT_MARTS_FULL_REFRESH_SELECTOR> ...
       dbt test --select tag:mart ...
7. Пишет результат в control.dbt_runs; результаты каждого dbt-теста
   персистятся в control.dq_test_results (см. _shared/dq.py).

ПРЕДУПРЕЖДЕНИЯ для ручного последовательного прогона без оркестратора
(instacart_transform_v2 → instacart_dds_transform_v2 →
instacart_marts_transform_v2, каждый — после DagRun state=success
предыдущего):

1. `batch_num` ОБЯЗАТЕЛЬНО передавать явно во всех трёх запусках:
       airflow dags trigger instacart_marts_transform_v2 -c '{"batch_num": N}'
   Если его не передать, DAG возьмёт батч из Variable `instacart_last_batch`,
   которая указывает на устаревший батч (5 от 2026-10-08). Ошибки не будет —
   молча обработается не тот батч. Так как `instacart_batch_load_v2`
   пропускается, Variable не обновляется и остаётся устаревшей.
2. Контракт требует success-строку в `raw.load_log`
   (operation='load_batch', status='success') именно для батча N — её же
   требуют instacart_transform_v2 и instacart_dds_transform_v2. Пропуск этапа
   загрузки допустим, только если такая строка уже есть (для данного проекта
   условие выполнено для всех батчей 0–29).

Переменные окружения:
POSTGRES_CONN_ID='dwh_postgres'
DBT_MARTS_RUN_SELECTOR='tag:mart'
DBT_MARTS_TEST_SELECTOR='tag:mart'
DBT_MARTS_FULL_REFRESH_SELECTOR='tag:mart'
MARTS_UPSTREAM_DAG_IDS='instacart_dds_transform,instacart_dds_transform_v2'
DBT_MARTS_TIMEOUT_SECONDS=7200   # не задан → DBT_TIMEOUT_SECONDS → 7200
DBT_THREADS=<N>   # >0 → добавить `--threads N` к dbt run/test

Параметры запуска:
{
  "batch_num": 5,                      # optional; если нет — из Variable (см. ПРЕДУПРЕЖДЕНИЕ 1)
  "cooccurrence_min_support": 100,     # optional; если нет — дефолт из dbt_project.yml
  "full_refresh": false                # optional; true → --full-refresh для run
}

AUTHOR: Alexander
PROJECT: OTUS DE-2026-06 Project work
DATE: 2026
"""
from __future__ import annotations

import logging
import os
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task, TriggerRule

from _shared.audit import (
    audit_status,
    collect_task_states,
    fail_if_audit_failed,
    insert_dbt_run,
    resolve_audit_batch_num,
)
from _shared.config import (
    COMMON_DAG_ARGS,
    NUM_BATCHES,
    POSTGRES_CONN_ID,
    make_default_args,
)
from _shared.contract import latest_success_log, resolve_batch_num
from _shared.dbt import (
    latest_upstream_run,
    load_dag_id_list,
    require_upstream_dag_ids,
    run_dbt,
    selector_from_env,
    vars_json,
)
from _shared.dq import build_dq_context
from _shared.utils import as_int, optional_int

logger = logging.getLogger(__name__)

# =====================================================
# Configuration
# =====================================================

# Пустая строка из .env (KEY=) нормализуется к дефолту (selector_from_env) —
# селектор нельзя молча отключить; require_selector=True в задачах — доп. защита.
DBT_MARTS_RUN_SELECTOR = selector_from_env(
    'DBT_MARTS_RUN_SELECTOR',
    'tag:mart --exclude tag:mv_heavy',
)
DBT_MARTS_TEST_SELECTOR = selector_from_env(
    'DBT_MARTS_TEST_SELECTOR',
    'tag:mart --exclude tag:mv_heavy',
)
DBT_MARTS_FULL_REFRESH_SELECTOR = selector_from_env(
    'DBT_MARTS_FULL_REFRESH_SELECTOR',
    'tag:mart',
)
DBT_MARTS_FULL_REFRESH_TEST_SELECTOR = selector_from_env(
    'DBT_MARTS_FULL_REFRESH_TEST_SELECTOR',
    'tag:mart',
)

# Отдельный каталог артефактов dbt на DAG (защита от гонки параллельных прогонов).
DBT_TARGET_PATH = 'target/instacart_marts_transform_v2'

# B11: mart-прогон тяжелее staging/dds (dbt test по ~33.8M строк
# fct_order_items_enriched), поэтому таймаут собственный.
# Приоритет: DBT_MARTS_TIMEOUT_SECONDS → DBT_TIMEOUT_SECONDS → 7200.
DBT_MARTS_TIMEOUT_SECONDS = int(
    os.getenv('DBT_MARTS_TIMEOUT_SECONDS')
    or os.getenv('DBT_TIMEOUT_SECONDS', '7200')
)

# Единственный источник — project/.env (MARTS_UPSTREAM_DAG_IDS).
# Дефолта в коде НЕТ намеренно: переименование upstream-DAG не должно
# требовать правки этого файла. Пусто → ошибка в check_marts_contract.
MARTS_UPSTREAM_DAG_IDS: tuple[str, ...] = load_dag_id_list('MARTS_UPSTREAM_DAG_IDS')

# retries: 1 сохранён (соответствует *_v2-конвенции): типичный прогон marts
# занимает минуты, ретрай дёшев и полезен при транзиентных сбоях соединения.
# Худший случай при этом ~8 ч — учтён в timeout_hours=9 этапа marts
# в instacart_orchestrator_v2.
default_args = make_default_args()


# =====================================================
# Helpers
# =====================================================

def _dbt_vars(contract: dict[str, Any]) -> dict[str, Any]:
    """
    Единый набор dbt-переменных для run и test.

    B15: контракт (результат check_marts_contract) — единственный артефакт
    валидации: batch_num уже приведён к int в resolve_batch_num,
    cooccurrence_min_support — в _resolve_cooccurrence_min_support,
    XCom round-trip сохраняет int. Повторное приведение здесь не нужно.

    cooccurrence_min_support передаём только если он явно задан пользователем.
    Иначе действует дефолт из dbt_project.yml.
    """
    dbt_vars: dict[str, Any] = {'batch_num': contract['batch_num']}

    cooccurrence_min_support = contract.get('cooccurrence_min_support')
    if cooccurrence_min_support is not None:
        dbt_vars['cooccurrence_min_support'] = cooccurrence_min_support

    return dbt_vars


def _resolve_cooccurrence_min_support(params: dict) -> int | None:
    """
    Разрешает порог поддержки для fct_product_cooccurrence.

    Если параметр не задан — возвращаем None, чтобы не переопределять
    дефолт из dbt_project.yml.
    """
    value = params.get('cooccurrence_min_support')

    if value in (None, ''):
        return None

    cooccurrence_min_support = as_int(
        value,
        'params.cooccurrence_min_support',
    )

    if cooccurrence_min_support < 1:
        raise ValueError(
            'cooccurrence_min_support must be >= 1, got '
            f'{cooccurrence_min_support}'
        )

    return cooccurrence_min_support


def _resolve_audit_params(context: dict) -> tuple[int | None, int | None, bool]:
    """
    B14: единственная точка разрешения аудит-параметров прогона.

    Приоритет источников:
    1. XCom задачи check_marts_contract (факт прогона);
    2. params запуска;
    3. Variable-контракт `instacart_last_batch` (только для batch_num,
       через общий resolve_audit_batch_num).

    Возвращает (batch_num, cooccurrence_min_support, full_refresh).
    batch_num может остаться None, если все источники пусты — аудит
    фиксирует это как есть. full_refresh всегда bool: при отсутствии XCom
    берётся сразу из params, промежуточное состояние None не вводится —
    мёртвая ветка повторной проверки удалена.
    """
    params = context.get('params') or {}

    contract_result = context['ti'].xcom_pull(task_ids='check_marts_contract')

    cooccurrence_min_support: int | None = None

    if isinstance(contract_result, dict):
        cooccurrence_min_support = optional_int(
            contract_result.get('cooccurrence_min_support'),
            'check_marts_contract.cooccurrence_min_support',
        )
        full_refresh = bool(contract_result.get('full_refresh') or False)
    else:
        full_refresh = bool(params.get('full_refresh') or False)

    # Fallback на параметры запуска.
    if cooccurrence_min_support is None:
        cooccurrence_min_support = optional_int(
            params.get('cooccurrence_min_support'),
            'params.cooccurrence_min_support',
        )

    batch_num = resolve_audit_batch_num(
        context,
        xcom_task_id='check_marts_contract',
    )

    return batch_num, cooccurrence_min_support, full_refresh


def _reconstruct_dbt_commands(
    batch_num: int | None,
    cooccurrence_min_support: int | None,
    full_refresh: bool,
) -> tuple[str, str]:
    """
    B13: fallback-реконструкция команд (run, test).

    Используется только если задача не оставила XCom (упала или не
    выполнялась). Для успешно выполненной задачи аудит берёт фактическую
    команду из её XCom — с --project-dir/--profiles-dir/--threads.
    """
    dbt_vars: dict[str, Any] = {'batch_num': batch_num}

    if cooccurrence_min_support is not None:
        dbt_vars['cooccurrence_min_support'] = cooccurrence_min_support

    dbt_vars_json = vars_json(dbt_vars)

    run_selector = (
        DBT_MARTS_FULL_REFRESH_SELECTOR
        if full_refresh
        else DBT_MARTS_RUN_SELECTOR
    )
    test_selector = (
        DBT_MARTS_FULL_REFRESH_TEST_SELECTOR
        if full_refresh
        else DBT_MARTS_TEST_SELECTOR
    )

    full_refresh_flag = '--full-refresh ' if full_refresh else ''

    return (
        f'dbt run {full_refresh_flag}--select {run_selector} --vars {dbt_vars_json}',
        f'dbt test --select {test_selector} --vars {dbt_vars_json}',
    )


# =====================================================
# check_marts_contract: SQL
# =====================================================

_DDS_COUNTS_SQL = """
SELECT
    (
        SELECT count(*)
        FROM dds.fct_orders
        WHERE src_batch_num = %s
    ) AS orders_count,
    (
        SELECT count(*)
        FROM dds.fct_order_items
        WHERE src_batch_num = %s
    ) AS order_items_count,
    (
        SELECT count(*)
        FROM dds.dim_products
    ) AS products_count,
    (
        SELECT count(*)
        FROM dds.dim_users
        WHERE current_flag = true
    ) AS current_users_count
"""


# =====================================================
# check_marts_contract: частные хелперы
# =====================================================

def _dds_counts(hook: PostgresHook, batch_num: int) -> tuple[int, int, int, int]:
    """Счётчики DDS по батчу и измерениям; ValueError, если данных нет."""
    row = hook.get_first(
        _DDS_COUNTS_SQL,
        parameters=(batch_num, batch_num),
    )

    if row is None:
        raise ValueError('Cannot read DDS counts')

    orders_count = int(row[0] or 0)
    order_items_count = int(row[1] or 0)
    products_count = int(row[2] or 0)
    current_users_count = int(row[3] or 0)

    if orders_count == 0:
        raise ValueError(
            f'dds.fct_orders has no rows for batch_num={batch_num}.'
        )

    if order_items_count == 0:
        raise ValueError(
            f'dds.fct_order_items has no rows for batch_num={batch_num}.'
        )

    if products_count == 0:
        raise ValueError('dds.dim_products is empty')

    if current_users_count == 0:
        raise ValueError('dds.dim_users has no current rows')

    return (
        orders_count,
        order_items_count,
        products_count,
        current_users_count,
    )


# =====================================================
# Tasks
# =====================================================

@task
def check_marts_contract(**context) -> dict:
    """
    Проверяет готовность к построению mart-слоя.

    Логика:
    1. Список upstream dag_id берётся из env MARTS_UPSTREAM_DAG_IDS (обязателен).
    2. Если передан params.batch_num — используем его как ручной override.
       Иначе берём batch_num из Variable `instacart_last_batch`.
    3. Проверяем, что в raw.load_log есть успешная загрузка этого батча.
    4. Проверяем, что последний прогон upstream DDS
       для этого батча завершился со статусом SUCCESS.
    5. Проверяем, что в dds есть данные по этому батчу.
    6. Проверяем, что измерения не пусты.
    """
    upstream_ids = require_upstream_dag_ids(
        MARTS_UPSTREAM_DAG_IDS,
        env_name='MARTS_UPSTREAM_DAG_IDS',
        kind='DDS',
        example='instacart_dds_transform,instacart_dds_transform_v2',
    )

    params = context.get('params') or {}
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    batch_num, contract = resolve_batch_num(
        params,
        empty_hint='Run upstream pipeline first or pass params.batch_num.',
    )
    cooccurrence_min_support = _resolve_cooccurrence_min_support(params)
    full_refresh = bool(params.get('full_refresh') or False)

    raw_log_row = latest_success_log(hook, batch_num)
    upstream_dag_id, _ = latest_upstream_run(hook, batch_num, upstream_ids)

    (
        dds_orders_count,
        dds_order_items_count,
        dds_products_count,
        dds_current_users_count,
    ) = _dds_counts(hook, batch_num)

    return {
        'batch_num': batch_num,
        'cooccurrence_min_support': cooccurrence_min_support,
        'full_refresh': full_refresh,
        'contract_present': contract is not None,
        'upstream_dag_id': upstream_dag_id,
        'raw_load_log': {
            'orders_loaded': int(raw_log_row[0] or 0),
            'order_products_loaded': int(raw_log_row[1] or 0),
            'finished_at': str(raw_log_row[2]) if raw_log_row[2] is not None else None,
        },
        'dds': {
            'orders_count': dds_orders_count,
            'order_items_count': dds_order_items_count,
            'products_count': dds_products_count,
            'current_users_count': dds_current_users_count,
        },
    }


@task
def run_dbt_marts(contract: dict) -> dict:
    """
    Запускает dbt run для mart.

    Обычный прогон:
        --select tag:mart

    full_refresh=true:
        --full-refresh --select <DBT_MARTS_FULL_REFRESH_SELECTOR>
    """
    full_refresh = bool(contract.get('full_refresh') or False)

    selector = (
        DBT_MARTS_FULL_REFRESH_SELECTOR
        if full_refresh
        else DBT_MARTS_RUN_SELECTOR
    )

    return run_dbt(
        'run',
        selector,
        _dbt_vars(contract),
        timeout_seconds=DBT_MARTS_TIMEOUT_SECONDS,
        full_refresh=full_refresh,
        require_selector=True,
        target_path=DBT_TARGET_PATH,
    )


@task
def run_dbt_marts_tests(contract: dict, **context) -> dict:
    """
    Запускает dbt test для mart.

    Селектор симметричен run_dbt_marts: при per-batch прогоне (full_refresh=false)
    тестируется DBT_MARTS_TEST_SELECTOR (без mv_heavy — эти MV могут отсутствовать
    после DROP ... CASCADE при пересборке dds.dim_products/staging в DDS-DAG);
    при full_refresh=true тестируется весь tag:mart (включая mv_heavy).

    Результаты каждого теста персистятся в control.dq_test_results (dq_context).
    """
    full_refresh = bool(contract.get('full_refresh') or False)
    selector = (
        DBT_MARTS_FULL_REFRESH_TEST_SELECTOR
        if full_refresh
        else DBT_MARTS_TEST_SELECTOR
    )
    return run_dbt(
        'test',
        selector,
        _dbt_vars(contract),
        timeout_seconds=DBT_MARTS_TIMEOUT_SECONDS,
        require_selector=True,
        target_path=DBT_TARGET_PATH,
        dq_context=build_dq_context(
            context,
            batch_num=contract['batch_num'],
            layer='mart',
            default_dag_id='instacart_marts_transform_v2',
        ),
    )


_AUDITED_TASKS = (
    'check_marts_contract',
    'run_dbt_marts',
    'run_dbt_marts_tests',
)


@task(trigger_rule=TriggerRule.ALL_DONE)
def log_dbt_result(**context) -> dict:
    """
    Пишет итог в control.dbt_runs независимо от успеха или падения.

    Использует триггерное правило ALL_DONE, чтобы зафиксировать результат,
    даже если одна из предыдущих задач упала.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    ti = context['ti']

    # B14: аудит-параметры разрешаются единственным хелпером
    # (XCom check_marts_contract → params → Variable-контракт).
    batch_num, cooccurrence_min_support, full_refresh = _resolve_audit_params(context)

    # В Airflow 3 task-процесс не имеет доступа к метаданным БД, поэтому
    # состояния задач определяем через XCom: успешная задача оставляет
    # return_value, упавшая/незапущенная — нет.
    states = collect_task_states(ti, _AUDITED_TASKS)
    status, message = audit_status(states)

    # B13: dbt_command — фактические команды из XCom run/test задач;
    # реконструкция — только для задач, не оставивших XCom.
    fallback_run_command, fallback_test_command = _reconstruct_dbt_commands(
        batch_num,
        cooccurrence_min_support,
        full_refresh,
    )

    def actual_command(task_id: str, fallback: str) -> str:
        result = ti.xcom_pull(task_ids=task_id)
        if isinstance(result, dict) and result.get('command'):
            return str(result['command'])
        return fallback

    dbt_command = '; '.join((
        actual_command('run_dbt_marts', fallback_run_command),
        actual_command('run_dbt_marts_tests', fallback_test_command),
    ))

    insert_dbt_run(
        hook,
        context,
        default_dag_id='instacart_marts_transform_v2',
        batch_num=batch_num,
        dbt_command=dbt_command,
        status=status,
        message=message,
    )

    fail_if_audit_failed(
        status,
        dag_id=str(context.get('dag_id') or 'instacart_marts_transform_v2'),
        batch_num=batch_num,
        message=message,
    )

    return {
        'status': status,
        'batch_num': batch_num,
        'full_refresh': full_refresh,
        'cooccurrence_min_support': cooccurrence_min_support,
        'states': states,
    }


# =====================================================
# DAG definition
# =====================================================

@dag(
    dag_id='instacart_marts_transform_v2',
    default_args=default_args,
    description='dbt mart run and tests after successful DDS transform (v2)',
    **COMMON_DAG_ARGS,
    tags=['dwh', 'instacart', 'dbt', 'mart'],
    params={
        'batch_num': Param(
            None,
            type=['integer', 'null'],
            minimum=0,
            maximum=NUM_BATCHES - 1,
            description='Batch number to process (0-29). If null, use Variable contract.',
        ),
        'cooccurrence_min_support': Param(
            None,
            type=['integer', 'null'],
            minimum=1,
            description='Optional override for fct_product_cooccurrence support threshold.',
        ),
        'full_refresh': Param(
            False,
            type='boolean',
            description='Use --full-refresh for dbt run (after MV SQL changes).',
        ),
    },
    doc_md=__doc__,
)
def instacart_marts_transform_v2_dag():
    contract = check_marts_contract()
    run = run_dbt_marts(contract)
    tests = run_dbt_marts_tests(contract)
    log = log_dbt_result()

    # dbt test — только после успешного dbt run; аудит — при любом исходе.
    # noinspection PyStatementEffect,PyTypeChecker
    contract >> run >> tests  # type: ignore[arg-type]

    # noinspection PyStatementEffect,PyTypeChecker
    [contract, run, tests] >> log  # type: ignore[arg-type]


instacart_marts_transform_v2_instance = instacart_marts_transform_v2_dag()
