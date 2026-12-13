"""Аудит прогонов DAG-ов в control.dbt_runs."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk.exceptions import AirflowFailException

from _shared.config import BATCH_CONTRACT_VAR
from _shared.contract import load_contract
from _shared.utils import optional_int

if TYPE_CHECKING:
    from airflow.models.dagrun import DagRun

logger = logging.getLogger(__name__)

AUDIT_INSERT_SQL = """
INSERT INTO control.dbt_runs (
    dag_id,
    run_id,
    logical_ts,
    batch_num,
    dbt_command,
    status,
    started_at,
    finished_at,
    message
)
VALUES (%s, %s, %s, %s, %s, %s, COALESCE(%s, now()), now(), %s)
"""


def collect_task_states(ti, task_ids) -> dict[str, str]:
    """success если задача оставила XCom, иначе failed; порядок — порядок task_ids."""
    return {
        task_id: 'success' if ti.xcom_pull(task_ids=task_id) is not None else 'failed'
        for task_id in task_ids
    }


def audit_status(states: dict[str, str]) -> tuple[str, str]:
    success = all(state == 'success' for state in states.values())
    status = 'SUCCESS' if success else 'FAILED'
    message = '; '.join(
        f'{task_id}={state}'
        for task_id, state in states.items()
    )
    return status, message


def resolve_audit_batch_num(
    context: dict,
    *,
    xcom_task_id: str | None = None,
) -> int | None:
    """Приоритет XCom (если задан) → params.batch_num → Variable-контракт."""
    batch_num: int | None = None

    if xcom_task_id is not None:
        contract_result = context['ti'].xcom_pull(task_ids=xcom_task_id)
        if isinstance(contract_result, dict):
            batch_num = optional_int(
                contract_result.get('batch_num'),
                f'{xcom_task_id}.batch_num',
            )

    if batch_num is None:
        params = context.get('params') or {}
        batch_num = optional_int(params.get('batch_num'), 'params.batch_num')

    if batch_num is None:
        contract = load_contract(strict=False)
        if contract is not None:
            batch_num = optional_int(
                contract.get('batch_num'),
                f'{BATCH_CONTRACT_VAR}.batch_num',
            )

    return batch_num


def insert_dbt_run(
    hook: PostgresHook,
    context: dict,
    *,
    default_dag_id: str,
    batch_num: int | None,
    dbt_command: str,
    status: str,
    message: str,
) -> None:
    """Пишет строку аудита с текущими dag_id/run_id/logical_ts/started_at."""
    dag_id = str(context.get('dag_id') or default_dag_id)
    run_id = str(context.get('run_id') or 'unknown')
    logical_ts = context.get('logical_date')
    dag_run: DagRun | None = context.get('dag_run')
    started_at = dag_run.start_date if dag_run is not None else None

    hook.run(
        AUDIT_INSERT_SQL,
        parameters=(
            dag_id,
            run_id,
            logical_ts,
            batch_num,
            dbt_command,
            status,
            started_at,
            message,
        ),
    )


def fail_if_audit_failed(
    status: str,
    *,
    dag_id: str,
    batch_num: int | None,
    message: str,
) -> None:
    """
    Роняет конечную audit-задачу (TriggerRule.ALL_DONE), если аудит зафиксировал FAILED.

    В Airflow статус DagRun определяется по статусам leaf-задач. Без этого
    успешная запись FAILED в control.dbt_runs маскировала падение upstream-задач:
    DagRun получал state=success, а TriggerDagRunOperator в оркестраторе
    продолжал следующий этап вместо остановки конвейера.
    AirflowFailException завершает задачу без повторных попыток (retries),
    чтобы не плодить дубликаты строк в control.dbt_runs.
    """
    if status != 'SUCCESS':
        raise AirflowFailException(
            f'{dag_id} failed for batch_num={batch_num}: {message}'
        )
