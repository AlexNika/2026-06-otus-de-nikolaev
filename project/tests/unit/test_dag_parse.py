"""Проверка парсинга DAG-ов Airflow (TODO 5.1).

DagBag импортирует все файлы airflow/dags/ тем же механизмом, что и
scheduler: тест ловит синтаксические ошибки, битые импорты _shared и
ошибки построения графа до деплоя. Окружение изолировано в conftest.py
(AIRFLOW_HOME во временном каталоге, unit-test mode).
"""

from __future__ import annotations

import pytest
from airflow.models import DagBag
from airflow.sdk import TriggerRule
# DAG-и строятся через airflow.sdk — timetable именно sdk-класса
# (airflow.timetables.simple.NullTimetable — другой класс, isinstance не сработает).
from airflow.sdk.definitions.timetables.simple import NullTimetable

from conftest import PROJECT_ROOT

EXPECTED_DAG_IDS = {
    'instacart_batch_load_v2',
    'instacart_transform_v2',
    'instacart_dds_transform_v2',
    'instacart_marts_transform_v2',
    'instacart_orchestrator_v2',
}


@pytest.fixture(scope='module')
def dagbag():
    # Airflow 3: include_examples убран из DagBag — examples отключаются
    # AIRFLOW__CORE__LOAD_EXAMPLES=False (conftest.py).
    return DagBag(dag_folder=str(PROJECT_ROOT / 'airflow' / 'dags'), load_op_links=False)


# DAG-и берутся из dagbag.dags (in-memory результат парсинга), НЕ через
# dagbag.get_dag(): в Airflow 3 get_dag ходит в метаданные БД (serialized_dag),
# а unit-тесты парсинга не должны требовать инициализированную БД Airflow.


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_all_v2_dags_present(dagbag):
    # Строгое равенство (контракт AGENTS.md: активны только *_v2) —
    # случайно появившийся лишний/архивный DAG тоже должен падать.
    assert set(dagbag.dags) == EXPECTED_DAG_IDS


def test_dags_have_tasks_and_no_schedule(dagbag):
    for dag_id in EXPECTED_DAG_IDS:
        dag = dagbag.dags[dag_id]
        assert dag.tasks, f'{dag_id}: пустой граф'
        # DAG-и запускаются вручную/оркестратором, без расписания (schedule=None).
        assert isinstance(dag.timetable, NullTimetable), f'{dag_id}: неожиданное расписание'


def test_transform_pipeline_order(dagbag):
    dag = dagbag.dags['instacart_transform_v2']
    task_ids = {t.task_id for t in dag.tasks}
    assert {
        'check_batch_contract', 'check_source_freshness',
        'run_dbt_staging', 'run_dbt_tests', 'log_dbt_result',
    } <= task_ids
    # Свежесть — DQ-гейт перед staging; тесты — после run.
    assert 'check_batch_contract' in dag.get_task('check_source_freshness').upstream_task_ids
    assert 'check_source_freshness' in dag.get_task('run_dbt_staging').upstream_task_ids
    assert 'run_dbt_staging' in dag.get_task('run_dbt_tests').upstream_task_ids


def test_audit_task_runs_always(dagbag):
    # Аудит пишется при любом исходе upstream-задач (TriggerRule.ALL_DONE).
    for dag_id in (
        'instacart_transform_v2',
        'instacart_dds_transform_v2',
        'instacart_marts_transform_v2',
    ):
        log_task = dagbag.dags[dag_id].get_task('log_dbt_result')
        assert log_task.trigger_rule == TriggerRule.ALL_DONE
    orchestrator_log = dagbag.dags['instacart_orchestrator_v2'].get_task('log_orchestrator_result')
    assert orchestrator_log.trigger_rule == TriggerRule.ALL_DONE


def test_orchestrator_stages(dagbag):
    dag = dagbag.dags['instacart_orchestrator_v2']
    task_ids = {t.task_id for t in dag.tasks}
    for stage in ('batch_load', 'transform', 'dds', 'marts'):
        assert f'trigger_{stage}' in task_ids
