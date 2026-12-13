"""
DAG: instacart_orchestrator_v2
==============================
Клон `instacart_orchestrator` с исправлением дефектов (B1, B2, B5, B6, B11,
B17). Состав этапов, набор params ({'batch_num', 'start_from'}) и аудит в
control.dbt_runs соответствуют оригиналу; отличия:

- B1: `fail_when_dag_is_paused=True` на всех четырёх триггерах — если
  дочерний DAG на паузе, задача падает мгновенно с DagIsPaused (с именем
  DAG'а), а не pokает до execution_timeout с ничего не объясняющей ошибкой;
- B2: `deferrable=True` на всех четырёх триггерах — ожидание детского
  DagRun не держит Celery-слот (поллинг ведёт триггерер);
- B5: внутрифайловый DRY — единая таблица STAGES и цикл построения графа
  вместо STAGE_ORDER + _STAGE_MARK_TASKS + четырёх почти идентичных блоков;
  task_id выводятся из имени этапа;
- B6: единая точка валидации batch_num и start_from — задача prepare_run
  (бросает при некорректном значении, никаких молчаливых фолбэков);
  choose_stage и аудит потребляют уже валидное значение из XCom;
- B11: per-stage таймауты триггеров (1/2/2/9 ч) вместо общих 3 ч:
  легитимный худший случай ребёнка marts ~8 ч (dbt run и dbt test по
  DBT_MARTS_TIMEOUT_SECONDS=7200 каждый, плюс retries: 1).
  ORCH_TRIGGER_TIMEOUT_HOURS остаётся глобальным переопределением;
- B17: conf ребёнка собирается через `| tojson` (оператор сам делает
  json.loads строкового conf), `render_template_as_native_obj` удалён.

Не правится осознанно (B7): этапы, которые даже не начинались из-за падения
более раннего, записываются в аудит как `failed` — семантика «нет XCom ⇒
не успех» намеренно совпадает с *_v2 DAG'ами, а message дополнительно несёт
failed_stage=<первый упавший>.

Проброс детских параметров (full_refresh, cooccurrence_min_support,
dim_date_padding_days) не реализован осознанно (B8, решение пользователя):
child conf строго {'batch_num': N}. Пересборка витрин после правки SQL MV —
автономным запуском instacart_marts_transform_v2 с {"full_refresh": true}.

Общие хелперы (конфиг, преобразования, аудит) вынесены в пакет
`airflow/plugins/_shared`; в файле остаётся только orchestrator-специфичная логика (STAGES, граф,
ветвление, message). Импорты соседних DAG-файлов не используются.

Назначение:
Сквозной запуск полного батчевого pipeline:
    raw load -> staging -> dds -> mart

Последовательность:
    instacart_batch_load_v2
      -> instacart_transform_v2
        -> instacart_dds_transform_v2
          -> instacart_marts_transform_v2

Целевой сценарий (решение пользователя):
Этап загрузки raw пропускается — данные уже лежат в raw.* по всем 30 батчам:
    {"batch_num": N, "start_from": "transform"}
Это законно: все три DAG'а цепочки требуют success-строку в raw.load_log для
батча N (есть для всех батчей 0–29), а остальные контракты достраиваются
каждым ребёнком сам в control.dbt_runs. instacart_batch_load_v2 остаётся в
графе и покрывается веткой skip, но в основном сценарии не выполняется.

Управление точкой старта:
Параметр `start_from` позволяет начать прогон с любого этапа.

Примеры:
    {"batch_num": 5, "start_from": "batch_load"}
        полный прогон: batch_load -> transform -> dds -> marts

    {"batch_num": 5, "start_from": "transform"}
        staging -> dds -> marts
        Используется, если raw-батч уже загружен (основной сценарий).

    {"batch_num": 5, "start_from": "dds"}
        dds -> marts
        Используется, если staging уже успешно собран.

    {"batch_num": 5, "start_from": "marts"}
        только marts
        Используется, если dds уже успешно собран.

Важно:
Пропуск этапа не отключает контрактные проверки дочерних DAG.
Например, если начать с `dds`, инстанс `instacart_dds_transform_v2`
всё равно проверит успешный прогон `instacart_transform_v2`
в `control.dbt_runs`.

Особенности:
- ручной запуск, schedule=None;
- обязательный параметр `batch_num`;
- каждый дочерний DAG запускается через TriggerDagRunOperator
  (wait_for_completion=True, deferrable=True, fail_when_dag_is_paused=True);
- если любой выполняемый этап падает, следующие не запускаются;
- обрыв триггера по execution_timeout НЕ останавливает детский DagRun:
  перед повторным запуском оркестратора убедитесь, что детский run завершился
  (max_active_runs=1 у ребёнка иначе оставит новый DagRun в queued), и
  перезапускайте оркестратор со start_from упавшего этапа;
- аудит пишется в существующую таблицу control.dbt_runs.

Переменные окружения:
POSTGRES_CONN_ID='dwh_postgres'
ORCH_BATCH_LOAD_DAG_ID='instacart_batch_load_v2'
ORCH_TRANSFORM_DAG_ID='instacart_transform_v2'
ORCH_DDS_DAG_ID='instacart_dds_transform_v2'
ORCH_MARTS_DAG_ID='instacart_marts_transform_v2'
ORCH_POKE_INTERVAL_SECONDS=30
ORCH_TRIGGER_TIMEOUT_HOURS=   # не задано → per-stage дефолты из STAGES (1/2/2/9)

AUTHOR: Alexander
PROJECT: OTUS DE-2026-06 Project work
DATE: 2026
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

try:
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
except ImportError as e:
    raise ImportError(
        'TriggerDagRunOperator is not available. '
        'Install apache-airflow-providers-standard into the Airflow image '
        '(scheduler, worker, apiserver, dag-processor).'
    ) from e

from airflow.sdk import Param, dag, task, TriggerRule

from _shared.audit import fail_if_audit_failed, insert_dbt_run
from _shared.config import (
    COMMON_DAG_ARGS,
    NUM_BATCHES,
    POSTGRES_CONN_ID,
    make_default_args,
)
from _shared.utils import as_int, optional_int, validate_batch_num

logger = logging.getLogger(__name__)

# =====================================================
# Configuration
# =====================================================

POKE_INTERVAL_SECONDS = int(os.getenv('ORCH_POKE_INTERVAL_SECONDS', '30'))


@dataclass(frozen=True)
class _Stage:
    """Описание одного этапа сквозного pipeline (B5)."""

    name: str            # 'batch_load' | 'transform' | 'dds' | 'marts'
    dag_id_env: str      # 'ORCH_BATCH_LOAD_DAG_ID' | ...
    default_dag_id: str  # 'instacart_batch_load_v2' | ... | 'instacart_marts_transform_v2'
    timeout_hours: int   # per-stage execution_timeout триггера (B11), с запасом

    @property
    def dag_id(self) -> str:
        """dag_id ребёнка: env имеет приоритет над дефолтом."""
        return os.getenv(self.dag_id_env, self.default_dag_id)

    @property
    def choose_task_id(self) -> str:
        return f'choose_{self.name}'

    @property
    def skip_task_id(self) -> str:
        return f'skip_{self.name}'

    @property
    def trigger_task_id(self) -> str:
        return f'trigger_{self.name}'

    @property
    def mark_task_id(self) -> str:
        return f'mark_{self.name}_success'


# B5: единственный источник правды о графе — этапы в порядке выполнения.
# B11: timeout_hours — per-stage потолок ожидания ребёнка с запасом над его
# легитимным худшим случаем. marts: dbt run и dbt test по
# DBT_MARTS_TIMEOUT_SECONDS=7200 каждый плюс retries: 1 → ~8 ч → берём 9.
STAGES: tuple[_Stage, ...] = (
    _Stage(
        name='batch_load',
        dag_id_env='ORCH_BATCH_LOAD_DAG_ID',
        default_dag_id='instacart_batch_load_v2',
        timeout_hours=1,
    ),
    _Stage(
        name='transform',
        dag_id_env='ORCH_TRANSFORM_DAG_ID',
        default_dag_id='instacart_transform_v2',
        timeout_hours=2,
    ),
    _Stage(
        name='dds',
        dag_id_env='ORCH_DDS_DAG_ID',
        default_dag_id='instacart_dds_transform_v2',
        timeout_hours=2,
    ),
    _Stage(
        name='marts',
        dag_id_env='ORCH_MARTS_DAG_ID',
        default_dag_id='instacart_marts_transform_v2',
        timeout_hours=9,
    ),
)

STAGE_NAMES: tuple[str, ...] = tuple(stage.name for stage in STAGES)

DEFAULT_START_FROM = STAGE_NAMES[0]

# Глобальное переопределение per-stage таймаутов. Не задано → у каждого
# этапа свой timeout_hours из STAGES (1/2/2/9). ВНИМАНИЕ: если задать
# значение меньше запаса этапа (например 3), оно применится ко ВСЕМ этапам,
# включая marts с легитимным худшим случаем ~8 ч — воспроизведётся B11.
_trigger_timeout_override = os.getenv('ORCH_TRIGGER_TIMEOUT_HOURS', '').strip()
TRIGGER_TIMEOUT_OVERRIDE_HOURS: int | None = (
    int(_trigger_timeout_override) if _trigger_timeout_override else None
)

# B17: conf ребёнка — Jinja-строка с `| tojson`; TriggerDagRunOperator сам
# разбирает строковый conf через json.loads, поэтому batch_num остаётся int
# и render_template_as_native_obj не нужен.
_CHILD_CONF_TEMPLATE = (
    "{{ ti.xcom_pull(task_ids='prepare_run')['confs']['%s'] | tojson }}"
)

# Для оркестратора осознанно не делаем автоматические retries:
# повторный автоматический запуск упавшего дочернего pipeline может привести
# к лишним триггерам. Повторный запуск лучше делать вручную.
default_args = make_default_args(retries=0, retry_delay=None)


# =====================================================
# Helpers
# =====================================================

def _stage_execution_timeout(stage: _Stage) -> timedelta:
    """execution_timeout триггера этапа: глобальный override или per-stage дефолт."""
    hours = (
        TRIGGER_TIMEOUT_OVERRIDE_HOURS
        if TRIGGER_TIMEOUT_OVERRIDE_HOURS is not None
        else stage.timeout_hours
    )
    return timedelta(hours=hours)


# =====================================================
# prepare_run: единая точка валидации (B6)
# =====================================================

@task
def prepare_run(**context) -> dict:
    """
    Валидирует параметры запуска и готовит conf для детей (B6).

    Единственная точка валидации:
    - batch_num обязателен, 0 <= N < NUM_BATCHES;
    - start_from строго из STAGE_NAMES — при некорректном значении бросаем,
      никаких молчаливых фолбэков (choose_stage и аудит потребляют уже
      валидное значение из XCom и повторно не валидируют).

    `confs` — словарь по этапам (а не один общий dict) намеренно: это точка
    расширения, если проброс детских параметров когда-нибудь понадобится.
    Сейчас содержимое всех четырёх идентично — {'batch_num': N}.
    """
    params = context.get('params') or {}

    raw_batch_num = params.get('batch_num')
    if raw_batch_num in (None, ''):
        raise ValueError(
            'params.batch_num is mandatory. '
            'Example: {"batch_num": 5, "start_from": "transform"}'
        )

    batch_num = as_int(raw_batch_num, 'params.batch_num')
    validate_batch_num(batch_num)

    raw_start_from = params.get('start_from')
    if raw_start_from not in STAGE_NAMES:
        raise ValueError(
            f'start_from must be one of {list(STAGE_NAMES)}, got {raw_start_from!r}'
        )

    return {
        'batch_num': batch_num,
        'start_from': str(raw_start_from),
        'confs': {stage.name: {'batch_num': batch_num} for stage in STAGES},
    }


# =====================================================
# Branch / skip / mark tasks
# =====================================================

@task.branch
def choose_stage(stage: str, prepared: dict) -> str:
    """
    Выбирает, выполнять этап или пропустить.

    start_from берётся из результата prepare_run (уже валиден, B6) —
    повторная валидация здесь не выполняется.

    Если этап равен или позже `start_from`, запускается соответствующий
    TriggerDagRunOperator `trigger_<stage>`; иначе управление передаётся
    в служебную задачу `skip_<stage>`.
    """
    start_index = STAGE_NAMES.index(str(prepared['start_from']))
    stage_index = STAGE_NAMES.index(stage)

    if stage_index >= start_index:
        return f'trigger_{stage}'

    return f'skip_{stage}'


@task
def skip_stage(stage: str) -> dict:
    """
    Служебная задача для пропуска этапа.

    Она нужна, чтобы branch-логика могла явно передать управление дальше,
    не запуская соответствующий триггер.
    """
    logger.info('Stage %s is skipped by start_from parameter.', stage)
    return {
        'stage': stage,
        'status': 'skipped',
    }


@task
def mark_stage_success(stage: str) -> dict:
    """
    Маркер успешного прохождения этапа.

    Сам триггер уже дождался завершения дочернего DAG через
    wait_for_completion=True. Эта задача нужна для:
    1. Явной фиксации успеха этапа в XCom.
    2. Надёжного аудита в log_orchestrator_result без доступа к метаданным БД.
    """
    return {
        'stage': stage,
        'status': 'success',
    }


# =====================================================
# Audit
# =====================================================

@task(trigger_rule=TriggerRule.ALL_DONE)
def log_orchestrator_result(**context) -> dict:
    """
    Пишет итог сквозного прогона в control.dbt_runs.

    Использует триггерное правило ALL_DONE, чтобы зафиксировать результат,
    даже если один из этапов упал.

    batch_num и start_from читаются из XCom prepare_run; если XCom нет
    (prepare_run упал) — batch_num=None, start_from='unknown', все этапы
    помечаются failed.

    B7 (осознанно): этапы, которые даже не начинались из-за падения более
    раннего, помечаются `failed` — «нет XCom ⇒ не успех», как в *_v2 DAG'ах;
    реально первый упавший этап message несёт в failed_stage=<имя>.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    ti = context['ti']

    prepared = ti.xcom_pull(task_ids='prepare_run')

    if isinstance(prepared, dict):
        batch_num = optional_int(prepared.get('batch_num'), 'prepare_run.batch_num')
        start_from = str(prepared.get('start_from') or 'unknown')
    else:
        batch_num = None
        start_from = 'unknown'

    known_start = start_from in STAGE_NAMES
    start_index = STAGE_NAMES.index(start_from) if known_start else 0

    states: dict[str, str] = {}

    for index, stage in enumerate(STAGES):
        if known_start and index < start_index:
            states[stage.name] = 'skipped'
            continue

        xcom_value = ti.xcom_pull(task_ids=stage.mark_task_id)
        states[stage.name] = 'success' if xcom_value is not None else 'failed'

    failed_required_stages = [
        stage.name
        for index, stage in enumerate(STAGES)
        if index >= start_index and states[stage.name] != 'success'
    ]

    success = not failed_required_stages
    status = 'SUCCESS' if success else 'FAILED'

    message = '; '.join(
        f'{stage.name}={states[stage.name]}'
        for stage in STAGES
    )

    message = f'start_from={start_from}; {message}'

    if not success:
        message = f'failed_stage={failed_required_stages[0]}; {message}'

    command = (
        f'orchestrator: start_from={start_from}; '
        + ' -> '.join(stage.dag_id for stage in STAGES)
        + f'; batch_num={batch_num}'
    )

    insert_dbt_run(
        hook,
        context,
        default_dag_id='instacart_orchestrator_v2',
        batch_num=batch_num,
        dbt_command=command,
        status=status,
        message=message,
    )

    fail_if_audit_failed(
        status,
        dag_id=str(context.get('dag_id') or 'instacart_orchestrator_v2'),
        batch_num=batch_num,
        message=message,
    )

    return {
        'status': status,
        'batch_num': batch_num,
        'start_from': start_from,
        'states': states,
    }


# =====================================================
# DAG definition
# =====================================================

@dag(
    dag_id='instacart_orchestrator_v2',
    default_args=default_args,
    description='End-to-end Instacart pipeline: raw -> staging -> dds -> mart (v2)',
    **COMMON_DAG_ARGS,
    tags=['dwh', 'instacart', 'orchestrator'],
    params={
        'batch_num': Param(
            None,
            type=['integer', 'null'],
            minimum=0,
            maximum=NUM_BATCHES - 1,
            description='Mandatory batch number to process (0-29).',
        ),
        'start_from': Param(
            DEFAULT_START_FROM,
            enum=list(STAGE_NAMES),
            description=(
                'Stage to start from. '
                'Stages before this one are skipped. '
                'Use transform if raw batch is already loaded.'
            ),
        ),
    },
    doc_md=__doc__,
)
def instacart_orchestrator_v2_dag():
    prepared = prepare_run()
    log = log_orchestrator_result()

    # B5: граф строится одним циклом по STAGES без ручного перечисления
    # рёбер; task_id выводятся из имени этапа:
    #   prepare_run >> choose_batch_load
    #   choose_X >> trigger_X >> mark_X >> choose_{X+1}
    #   choose_X >> skip_X    >> choose_{X+1}     (для X != marts)
    #   choose_marts >> trigger_marts >> mark_marts   (skip_marts не нужен:
    #       marts — последний этап, choose_marts всегда возвращает trigger)
    upstream_of_next_choose: list[Any] = []
    mark_tasks: list[Any] = []

    for index, stage in enumerate(STAGES):
        is_last_stage = index == len(STAGES) - 1

        choose = choose_stage.override(
            task_id=stage.choose_task_id,
            trigger_rule=(
                TriggerRule.ALL_SUCCESS
                if index == 0
                else TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
            ),
        )(stage.name, prepared)

        trigger = TriggerDagRunOperator(
            task_id=stage.trigger_task_id,
            trigger_dag_id=stage.dag_id,
            conf=_CHILD_CONF_TEMPLATE % stage.name,
            wait_for_completion=True,
            # B2: ожидание ребёнка не держит Celery-слот — поллинг ведёт
            # триггерер (сервис airflow-triggerer поднят и healthy).
            deferrable=True,
            # B1: ребёнок на паузе → мгновенный DagIsPaused с именем DAG'а
            # вместо бесполезного pokания до execution_timeout.
            fail_when_dag_is_paused=True,
            poke_interval=POKE_INTERVAL_SECONDS,
            # B11: per-stage потолок ожидания с запасом (или глобальный
            # override ORCH_TRIGGER_TIMEOUT_HOURS).
            execution_timeout=_stage_execution_timeout(stage),
            allowed_states=['success'],
            failed_states=['failed'],
        )

        mark = mark_stage_success.override(task_id=stage.mark_task_id)(stage.name)

        # noinspection PyStatementEffect,PyTypeChecker
        choose >> trigger >> mark  # type: ignore[arg-type]

        if index == 0:
            # noinspection PyStatementEffect,PyTypeChecker
            prepared >> choose  # type: ignore[arg-type]
        else:
            # choose_{X+1}: upstream — [mark_X, skip_X] (trigger_rule
            # NONE_FAILED_MIN_ONE_SUCCESS: пропуск этапа даёт success от
            # skip_X, падение trigger_X → upstream_failed останавливает
            # конвейер, а аудит ALL_DONE всё равно пишется).
            # noinspection PyStatementEffect,PyTypeChecker
            upstream_of_next_choose >> choose  # type: ignore[arg-type]

        mark_tasks.append(mark)

        if is_last_stage:
            continue

        skip = skip_stage.override(task_id=stage.skip_task_id)(stage.name)

        # noinspection PyStatementEffect,PyTypeChecker
        choose >> skip  # type: ignore[arg-type]

        upstream_of_next_choose = [mark, skip]

    # Аудит — при любом исходе.
    # noinspection PyStatementEffect,PyTypeChecker
    [prepared, *mark_tasks] >> log  # type: ignore[arg-type]


instacart_orchestrator_v2_instance = instacart_orchestrator_v2_dag()
