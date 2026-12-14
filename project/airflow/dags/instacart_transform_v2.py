"""
DAG: instacart_transform_v2
===========================
Рефакторинг-клон `instacart_transform`: логика, _journal и результаты идентичны,
отличается только `dag_id`.

Назначение:
    Трансформация загруженного батча из raw в staging через dbt,
    прогон тестов качества и аудит результата в control.dbt_runs.

Контракт с upstream:
    DAG instacart_batch_load публикует Airflow Variable `instacart_last_batch`:
        {
            "batch_num": int,
            "loaded_at": "UTC ISO-8601",
            "dag_run_id": str,
            "rows_loaded": {
                "orders": int,
                "order_products": int
            }
        }

    instacart_transform:
    1. Читает Variable.
    2. Сверяет контракт с raw.load_log.
    3. Проверяет, что справочники загружены.
    4. DQ-гейт свежести raw-слоя:
        dbt source freshness --select source:raw --vars '{"batch_num": N}'
       Пороги по _load_dt (warn 24 ч / error 48 ч) — в models/staging/sources.yml.
       Свежесть побатчевая (freshness.filter по _batch_num = N): свежий батч
       не маскирует протухший; batch_num = -1 — fallback на весь слой.
       error (exit 1) блокирует staging-трансформацию; warn (exit 0) — не блокирует.
       Справочники статичны, freshness для них не задан и не проверяется.
    5. Запускает:
        dbt run  --select staging --vars '{"batch_num": N}'
        dbt test --select staging source:* --exclude tag:mart --vars '{"batch_num": N}'
       Staging-вьюхи не содержат батч-фильтра и показывают весь raw-срез;
       --vars batch_num для staging сейчас no-op и передаётся на вырост —
       для будущего marts-слоя (incremental).
       --exclude tag:mart отсекает кросс-слойные mart-тесты (reconciliation
       raw/staging/dds/mart): dds/mart для текущего батча ещё не собраны.
    6. Пишет результат в control.dbt_runs; результаты каждого dbt-теста
       персистятся в control.dq_test_results (см. _shared/dq.py).

Примечание:
    Селектор тестов по умолчанию включает `source:*`, чтобы контролировать
    и сырой слой. Если это будет слишком тяжело по времени, можно задать
    переменные окружения:
        DBT_TEST_SELECTOR=staging --exclude tag:mart
        DBT_FRESHNESS_SELECTOR=source:raw   # какие источники проверять на свежесть
        DBT_THREADS=<N>   # >0 → добавить `--threads N` к dbt run/test;
                          # не задан/0 → threads из dbt/profiles.yml (поведение не меняется)
"""

from __future__ import annotations

import logging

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
from _shared.dbt import run_dbt, selector_from_env, vars_json
from _shared.dq import build_dq_context
from _shared.utils import as_int

logger = logging.getLogger(__name__)


# =====================================================
# Configuration
# =====================================================

# Что материализуем.
DBT_RUN_SELECTOR = selector_from_env('DBT_RUN_SELECTOR', 'staging')

# Что тестируем.
# По умолчанию тестируем и staging, и sources.
# Если нужно быстрее — переопределите через env:
#     DBT_TEST_SELECTOR=staging --exclude tag:mart
# --exclude tag:mart отсекает кросс-слойные mart-тесты (например
# assert_row_counts_reconciliation ссылается на staging/dds/mart и raw):
# на этом этапе dds/mart ещё не собраны для текущего батча.
DBT_TEST_SELECTOR = selector_from_env(
    'DBT_TEST_SELECTOR', 'staging source:* --exclude tag:mart'
)

# Какие источники проверяем на свежесть (dbt source freshness).
# source:raw охватывает orders и order_products; справочники без freshness
# в sources.yml пропускаются самим dbt.
# Пустая строка из .env (KEY=) нормализуется к дефолту — DQ-гейт нельзя
# молча отключить (selector_from_env).
DBT_FRESHNESS_SELECTOR = selector_from_env('DBT_FRESHNESS_SELECTOR', 'source:raw')

# Отдельный каталог артефактов dbt на DAG: параллельные ручные прогоны
# разных DAG-ов не перетирают target/run_results.json друг друга.
DBT_TARGET_PATH = 'target/instacart_transform_v2'


default_args = make_default_args()


# =====================================================
# Helpers
# =====================================================

def _verify_contract_rows(contract: dict | None, batch_num: int,
                          log_orders: int, log_order_products: int) -> None:
    """Сверяет rows_loaded контракта с load_log, если контракт про этот же батч.

    Сообщения об ошибках идентичны прежним двум блокам (orders, order_products).
    """
    if contract is None or contract.get('batch_num') != batch_num:
        return

    rows_loaded = contract.get('rows_loaded') or {}

    for name, log_value in (('orders', log_orders), ('order_products', log_order_products)):
        if rows_loaded.get(name) is None:
            continue
        contract_value = as_int(rows_loaded[name], f'rows_loaded.{name}')
        if contract_value != log_value:
            raise ValueError(
                f'Contract {name} mismatch for batch {batch_num}: '
                f'contract={contract_value}, load_log={log_value}'
            )


# =====================================================
# Tasks
# =====================================================

@task
def check_batch_contract(**context) -> dict:
    """
    Проверяет контракт после instacart_batch_load.

    Логика:
    1. Если передан params.batch_num — используем его как ручной override.
    2. Иначе берём batch_num из Variable `instacart_last_batch`.
    3. Проверяем, что в raw.load_log есть успешная загрузка этого батча.
    4. Если контракт соответствует батчу — сверяем rows_loaded из контракта
       со счётчиками из raw.load_log.
    5. Проверяем, что справочники не пусты.
    """
    params = context.get('params') or {}
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    batch_num, contract = resolve_batch_num(
        params,
        empty_hint='Run instacart_batch_load first or pass params.batch_num.',
    )
    log_row = latest_success_log(hook, batch_num)

    # Считаем один раз и переиспользуем в сверке и в возвращаемом словаре.
    log_orders = int(log_row[0] or 0)
    log_order_products = int(log_row[1] or 0)

    _verify_contract_rows(contract, batch_num, log_orders, log_order_products)
    reference_counts(hook)

    return {
        'batch_num': batch_num,
        'contract_present': contract is not None,
        'load_log': {
            'orders_loaded': log_orders,
            'order_products_loaded': log_order_products,
            'finished_at': str(log_row[2]) if log_row[2] is not None else None,
        },
    }


@task
def check_source_freshness(contract: dict) -> dict:
    """
    DQ-гейт свежести raw-слоя перед staging-трансформацией.

    dbt source freshness по _load_dt именно обрабатываемого батча
    (freshness.filter по _batch_num = batch_num; пороги warn 24 ч / error 48 ч
    в models/staging/sources.yml). error → exit 1 → задача падает,
    staging не запускается, аудит фиксирует FAILED и роняет DagRun.
    warn → exit 0 → трансформация продолжается.
    """
    batch_num = as_int(contract['batch_num'], 'contract.batch_num')
    return run_dbt(
        'source freshness',
        DBT_FRESHNESS_SELECTOR,
        {'batch_num': batch_num},
        require_selector=True,
        target_path=DBT_TARGET_PATH,
    )


@task
def run_dbt_staging(contract: dict) -> dict:
    """ Запускает dbt run для staging. """
    batch_num = as_int(contract['batch_num'], 'contract.batch_num')
    return run_dbt(
        'run',
        DBT_RUN_SELECTOR,
        {'batch_num': batch_num},
        require_selector=True,
        target_path=DBT_TARGET_PATH,
    )


@task
def run_dbt_tests(contract: dict, **context) -> dict:
    """
    Запускает dbt test.

    По умолчанию:
        --select staging source:* --exclude tag:mart

    Это улучшает контроль:
    - проверяются staging-модели;
    - проверяются источники, то есть сырые таблицы (включая сингулярные
      бизнес-правила tests/raw/);
    - кросс-слойные mart-тесты исключены (dds/mart ещё не собраны).

    Если тесты источников будут слишком тяжёлыми, можно оставить только:
        DBT_TEST_SELECTOR=staging --exclude tag:mart

    Результаты каждого теста персистятся в control.dq_test_results
    (dq_context; слой по умолчанию staging, source-тесты классифицируются
    в raw по manifest.json).
    """
    batch_num = as_int(contract['batch_num'], 'contract.batch_num')
    return run_dbt(
        'test',
        DBT_TEST_SELECTOR,
        {'batch_num': batch_num},
        require_selector=True,
        target_path=DBT_TARGET_PATH,
        dq_context=build_dq_context(
            context,
            batch_num=batch_num,
            layer='staging',
            default_dag_id='instacart_transform_v2',
        ),
    )


_AUDITED_TASKS = ('check_batch_contract', 'check_source_freshness', 'run_dbt_staging', 'run_dbt_tests')


@task(trigger_rule=TriggerRule.ALL_DONE)
def log_dbt_result(**context) -> dict:
    """
    Пишет итог в control.dbt_runs независимо от успеха или падения.

    Использует триггерное правило ALL_DONE, чтобы зафиксировать результат,
    даже если одна из предыдущих задач упала.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    # Пытаемся определить batch_num для аудита.
    batch_num = resolve_audit_batch_num(context)

    # В Airflow 3 task-процесс не имеет доступа к метаданным БД, поэтому
    # состояния задач определяем через XCom: успешная задача оставляет
    # return_value, упавшая/незапущенная — нет. (Переход на ti.get_task_states()
    # изменил бы записываемые значения — upstream_failed вместо failed.)
    ti = context['ti']

    states = collect_task_states(ti, _AUDITED_TASKS)
    status, message = audit_status(states)

    dbt_vars_json = vars_json({'batch_num': batch_num})
    dbt_command = (
        f'dbt source freshness --select {DBT_FRESHNESS_SELECTOR} --vars {dbt_vars_json}; '
        f'dbt run --select {DBT_RUN_SELECTOR} --vars {dbt_vars_json}; '
        f'dbt test --select {DBT_TEST_SELECTOR} --vars {dbt_vars_json}'
    )

    insert_dbt_run(
        hook,
        context,
        default_dag_id='instacart_transform_v2',
        batch_num=batch_num,
        dbt_command=dbt_command,
        status=status,
        message=message,
    )

    fail_if_audit_failed(
        status,
        dag_id=str(context.get('dag_id') or 'instacart_transform_v2'),
        batch_num=batch_num,
        message=message,
    )

    return {
        'status': status,
        'batch_num': batch_num,
        'states': states,
    }


# =====================================================
# DAG definition
# =====================================================

@dag(
    dag_id='instacart_transform_v2',
    default_args=default_args,
    description='dbt staging run and tests after Instacart batch load',
    **COMMON_DAG_ARGS,
    tags=['dwh', 'instacart', 'dbt', 'staging'],
    params={
        'batch_num': Param(
            None,
            type=['integer', 'null'],
            minimum=0,
            maximum=NUM_BATCHES - 1,
        ),
    },
    doc_md=__doc__,
)
def instacart_transform_v2_dag():
    contract = check_batch_contract()
    freshness = check_source_freshness(contract)
    run = run_dbt_staging(contract)
    tests = run_dbt_tests(contract)
    log = log_dbt_result()

    # Свежесть raw — DQ-гейт перед dbt run; dbt test — только после успешного
    # dbt run; аудит — при любом исходе. Рёбра contract→run и contract→tests
    # возникают неявно из передачи XComArg.
    # noinspection PyStatementEffect,PyTypeChecker
    contract >> freshness >> run >> tests  # type: ignore[arg-type]
    # noinspection PyStatementEffect,PyTypeChecker
    [contract, freshness, run, tests] >> log  # type: ignore[arg-type]


instacart_transform_v2_instance = instacart_transform_v2_dag()
