"""
DAG: instacart_dds_transform_v2
===============================
DRY-рефакторинг-клон `instacart_dds_transform` в стиле `instacart_transform_v2`:
логика, аудит в control.dbt_runs и состав возвращаемых словарей идентичны
оригиналу, отличия — helper-структура, DBT_THREADS и настраиваемый upstream-DAG.

Назначение:
    Построение DDS-слоя из готового staging через dbt,
    прогон тестов качества и аудит результата в control.dbt_runs.

Контракт с upstream:
    Один из DAG-ов upstream-трансформации (список — env `DDS_UPSTREAM_DAG_IDS`)
    должен успешно завершить обработку батча. Переменная ОБЯЗАТЕЛЬНАЯ:
    дефолта в коде НЕТ намеренно — переименование upstream-DAG не должно
    требовать правки этого файла. Пусто/не задано → понятная ошибка в рантайме
    задачи check_staging_contract.

instacart_dds_transform_v2:
1. Читает params.batch_num или Variable `instacart_last_batch`.
2. Проверяет успешную загрузку батча в raw.load_log.
3. Проверяет успешный прогон upstream-трансформации в control.dbt_runs
   (самая свежая строка по любому dag_id из DDS_UPSTREAM_DAG_IDS).
4. Проверяет, что в staging есть данные по этому батчу.
5. Запускает (фактические селекторы из env, по умолчанию):
     dbt run  --select staging dds --vars '{"batch_num": N, "dim_date_padding_days": M}'
     dbt test --select dds --exclude tag:mart --vars '{"batch_num": N, "dim_date_padding_days": M}'
   Staging-вьюхи пересоздаются на каждом прогоне (дешёвые), DDS-модели —
   incremental; тяжёлые staging/source-тесты по ~33M строк не дублируем,
   а `--exclude tag:mart` отсекает кросс-слойные mart-тесты (ссылающиеся на
   dds и mart одновременно, иначе на чистой БД тест упадёт до сборки mart).
6. Пишет результат в control.dbt_runs; результаты каждого dbt-теста
   персистятся в control.dq_test_results (см. _shared/dq.py).

Переменные окружения:
DBT_DDS_RUN_SELECTOR='staging dds'
DBT_DDS_TEST_SELECTOR='dds --exclude tag:mart'
DDS_UPSTREAM_DAG_IDS='instacart_transform,instacart_transform_v2'   # без дефолта!
DIM_DATE_PADDING_DAYS=365
DBT_THREADS=<N>   # >0 → добавить `--threads N` к dbt run/test;
                  # не задан/0 → threads из dbt/profiles.yml

Примечание про SCD Type 2 в dim_users:
    `order_date` в stg_orders синтезируется от фиксированного anchor-значения,
    поэтому last_order_date/first_order_date и агрегаты пользователя не меняются
    между прогонами одного и того же батча (батч = user_id % NUM_BATCHES, все
    заказы пользователя живут в одном батче). Как следствие: после первой полной
    сборки любой incremental-прогон даёт is_changed = false → 0 закрытых версий,
    у каждого пользователя ровно одна current-строка. Прогон идемпотентен;
    версионность SCD2 проверяется управляемым seed-демо (см. план).

Если передать в params:
{
    "batch_num": 1,
    "dim_date_padding_days": -1
}

то DAG обработает батч 1 и передаст в dbt запас календаря -1.
В модели dim_date отрицательное значение трактуется как "без запаса".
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
from _shared.contract import latest_success_log, reference_counts, resolve_batch_num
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

# Что материализуем (staging-вьюхи пересоздаются вместе с DDS).
DBT_DDS_RUN_SELECTOR = selector_from_env('DBT_DDS_RUN_SELECTOR', 'staging dds')

# Что тестируем: только DDS-модели и DDS-тесты.
# `--exclude tag:mart` обязателен для чистой БД: сингулярные тесты слоя mart
# (например assert_fct_orders_enriched_matches_dds) ссылаются на dds-таблицы
# и иначе подтягиваются селектором `dds` до первого прогона mart-DAG.
# Пустая строка из .env (KEY=) нормализуется к дефолту (selector_from_env).
DBT_DDS_TEST_SELECTOR = selector_from_env('DBT_DDS_TEST_SELECTOR', 'dds --exclude tag:mart')

# Отдельный каталог артефактов dbt на DAG (защита от гонки параллельных прогонов).
DBT_TARGET_PATH = 'target/instacart_dds_transform_v2'

# Единственный источник — project/.env (DDS_UPSTREAM_DAG_IDS).
# Дефолта в коде НЕТ намеренно: переименование upstream-DAG не должно
# требовать правки этого файла. Пусто → ошибка в check_staging_contract.
DDS_UPSTREAM_DAG_IDS: tuple[str, ...] = load_dag_id_list('DDS_UPSTREAM_DAG_IDS')

DEFAULT_DIM_DATE_PADDING_DAYS = 365

default_args = make_default_args()


# =====================================================
# Helpers
# =====================================================

def _dbt_vars(contract: dict) -> dict[str, Any]:
    """ Единый набор dbt-переменных для run и test. """
    return {
        'batch_num': as_int(contract['batch_num'], 'contract.batch_num'),
        'dim_date_padding_days': as_int(
            contract['dim_date_padding_days'],
            'contract.dim_date_padding_days',
        ),
    }


def _resolve_padding_days(params: dict[str, Any]) -> int:
    """
    Разрешает запас дней для dim_date.

    Приоритет:
    1. params.dim_date_padding_days
    2. переменная окружения DIM_DATE_PADDING_DAYS
    3. DEFAULT_DIM_DATE_PADDING_DAYS
    """
    padding_days = optional_int(
        params.get('dim_date_padding_days'),
        'params.dim_date_padding_days',
    )

    if padding_days is not None:
        return padding_days

    padding_days = optional_int(
        os.getenv('DIM_DATE_PADDING_DAYS'),
        'env DIM_DATE_PADDING_DAYS',
    )

    if padding_days is not None:
        return padding_days

    return DEFAULT_DIM_DATE_PADDING_DAYS


# =====================================================
# check_staging_contract: частные хелперы
# =====================================================

_STAGING_COUNTS_SQL = """
        SELECT
            (
                SELECT count(*)
                FROM staging.stg_orders
                WHERE src_batch_num = %s
            ) AS orders_count,
            (
                SELECT count(*)
                FROM staging.stg_order_products
                WHERE src_batch_num = %s
            ) AS order_products_count
        """


def _staging_counts(hook: PostgresHook, batch_num: int) -> tuple[int, int]:
    """Счётчики staging по батчу; ValueError, если в батче нет данных."""
    batch_counts = hook.get_first(
        _STAGING_COUNTS_SQL,
        parameters=(batch_num, batch_num),
    )

    if batch_counts is None:
        raise ValueError('Cannot read staging counts')

    stg_orders_count = int(batch_counts[0] or 0)
    stg_order_products_count = int(batch_counts[1] or 0)

    if stg_orders_count == 0:
        raise ValueError(
            f'staging.stg_orders has no rows for batch_num={batch_num}.'
        )

    if stg_order_products_count == 0:
        raise ValueError(
            f'staging.stg_order_products has no rows for batch_num={batch_num}.'
        )

    return stg_orders_count, stg_order_products_count


# =====================================================
# Tasks
# =====================================================

@task
def check_staging_contract(**context) -> dict:
    """
    Проверяет готовность к построению DDS.

    Логика:
    1. Список upstream dag_id берётся из env DDS_UPSTREAM_DAG_IDS (обязателен).
    2. Если передан params.batch_num — используем его как ручной override.
       Иначе берём batch_num из Variable `instacart_last_batch`.
    3. Проверяем, что в raw.load_log есть успешная загрузка этого батча.
    4. Проверяем, что последний прогон upstream-трансформации
       для этого батча завершился со статусом SUCCESS.
    5. Проверяем, что в staging есть данные по этому батчу.
    6. Проверяем, что справочники не пусты.
    """
    upstream_ids = require_upstream_dag_ids(
        DDS_UPSTREAM_DAG_IDS,
        env_name='DDS_UPSTREAM_DAG_IDS',
        kind='transform',
        example='instacart_transform,instacart_transform_v2',
    )

    params = context.get('params') or {}
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    batch_num, contract = resolve_batch_num(
        params,
        empty_hint=(
            'Run instacart_batch_load and instacart_transform first '
            'or pass params.batch_num.'
        ),
    )
    raw_log_row = latest_success_log(hook, batch_num)
    upstream_dag_id, _ = latest_upstream_run(hook, batch_num, upstream_ids)
    stg_orders_count, stg_order_products_count = _staging_counts(hook, batch_num)
    reference_counts(hook)

    padding_days = _resolve_padding_days(params)

    return {
        'batch_num': batch_num,
        'dim_date_padding_days': padding_days,
        'contract_present': contract is not None,
        'upstream_dag_id': upstream_dag_id,
        'raw_load_log': {
            'orders_loaded': int(raw_log_row[0] or 0),
            'order_products_loaded': int(raw_log_row[1] or 0),
            'finished_at': str(raw_log_row[2]) if raw_log_row[2] is not None else None,
        },
        'staging': {
            'orders_count': stg_orders_count,
            'order_products_count': stg_order_products_count,
        },
    }


@task
def run_dbt_dds(contract: dict) -> dict:
    """ Запускает dbt run для DDS (вместе со staging-вьюхами). """
    return run_dbt(
        'run',
        DBT_DDS_RUN_SELECTOR,
        _dbt_vars(contract),
        require_selector=True,
        target_path=DBT_TARGET_PATH,
    )


@task
def run_dbt_tests(contract: dict, **context) -> dict:
    """Запускает dbt test для DDS; результаты тестов — в control.dq_test_results."""
    return run_dbt(
        'test',
        DBT_DDS_TEST_SELECTOR,
        _dbt_vars(contract),
        require_selector=True,
        target_path=DBT_TARGET_PATH,
        dq_context=build_dq_context(
            context,
            batch_num=as_int(contract['batch_num'], 'contract.batch_num'),
            layer='dds',
            default_dag_id='instacart_dds_transform_v2',
        ),
    )


_AUDITED_TASKS = ('check_staging_contract', 'run_dbt_dds', 'run_dbt_tests')


@task(trigger_rule=TriggerRule.ALL_DONE)
def log_dbt_result(**context) -> dict:
    """
    Пишет итог в control.dbt_runs независимо от успеха или падения.

    Использует триггерное правило ALL_DONE, чтобы зафиксировать результат,
    даже если одна из предыдущих задач упала.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    params = context.get('params') or {}
    ti = context['ti']

    # Пытаемся взять фактические параметры из XCom задачи
    # check_staging_contract.
    contract_result = ti.xcom_pull(task_ids='check_staging_contract')

    padding_days: int | None = None

    if isinstance(contract_result, dict):
        padding_days = optional_int(
            contract_result.get('dim_date_padding_days'),
            'check_staging_contract.dim_date_padding_days',
        )

    # Fallback на параметры запуска.
    if padding_days is None:
        padding_days = optional_int(
            params.get('dim_date_padding_days'),
            'params.dim_date_padding_days',
        )

    # Fallback на переменную окружения / дефолт.
    if padding_days is None:
        padding_days = _resolve_padding_days(params)

    # batch_num: XCom check_staging_contract → params → Variable-контракт.
    batch_num = resolve_audit_batch_num(
        context,
        xcom_task_id='check_staging_contract',
    )

    # В Airflow 3 task-процесс не имеет доступа к метаданным БД, поэтому
    # состояния задач определяем через XCom: успешная задача оставляет
    # return_value, упавшая/незапущенная — нет.
    states = collect_task_states(ti, _AUDITED_TASKS)
    status, message = audit_status(states)

    dbt_vars_json = vars_json(
        {
            'batch_num': batch_num,
            'dim_date_padding_days': padding_days,
        }
    )

    dbt_command = (
        f'dbt run --select {DBT_DDS_RUN_SELECTOR} --vars {dbt_vars_json}; '
        f'dbt test --select {DBT_DDS_TEST_SELECTOR} --vars {dbt_vars_json}'
    )

    insert_dbt_run(
        hook,
        context,
        default_dag_id='instacart_dds_transform_v2',
        batch_num=batch_num,
        dbt_command=dbt_command,
        status=status,
        message=message,
    )

    fail_if_audit_failed(
        status,
        dag_id=str(context.get('dag_id') or 'instacart_dds_transform_v2'),
        batch_num=batch_num,
        message=message,
    )

    return {
        'status': status,
        'batch_num': batch_num,
        'dim_date_padding_days': padding_days,
        'states': states,
    }


# =====================================================
# DAG definition
# =====================================================

@dag(
    dag_id='instacart_dds_transform_v2',
    default_args=default_args,
    description='dbt DDS run and tests after successful staging transform (DRY v2)',
    **COMMON_DAG_ARGS,
    tags=['dwh', 'instacart', 'dbt', 'dds'],
    params={
        'batch_num': Param(
            None,
            type=['integer', 'null'],
            minimum=0,
            maximum=NUM_BATCHES - 1,
        ),
        'dim_date_padding_days': Param(
            None,
            type=['integer', 'null'],
            minimum=-1,
        ),
    },
    doc_md=__doc__,
)
def instacart_dds_transform_v2_dag():
    contract = check_staging_contract()
    run = run_dbt_dds(contract)
    tests = run_dbt_tests(contract)
    log = log_dbt_result()

    # dbt test — только после успешного dbt run; аудит — при любом исходе.
    # noinspection PyStatementEffect,PyTypeChecker
    contract >> run >> tests  # type: ignore[arg-type]
    # noinspection PyStatementEffect,PyTypeChecker
    [contract, run, tests] >> log  # type: ignore[arg-type]


instacart_dds_transform_v2_instance = instacart_dds_transform_v2_dag()
