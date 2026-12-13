"""Контракт `instacart_last_batch` и общие SQL-проверки raw-слоя."""

from __future__ import annotations

import json
import logging

from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable

from _shared.config import BATCH_CONTRACT_VAR
from _shared.utils import as_int, validate_batch_num

logger = logging.getLogger(__name__)

LATEST_SUCCESS_LOAD_LOG_SQL = """
                              SELECT orders_loaded,
                                     order_products_loaded,
                                     finished_at
                              FROM raw.load_log
                              WHERE batch_num = %s
                                AND operation = 'load_batch'
                                AND status = 'success'
                              ORDER BY id DESC
                              LIMIT 1 \
                              """

REFERENCE_COUNTS_SQL = """
                       SELECT (SELECT count(*) FROM raw.aisles),
                              (SELECT count(*) FROM raw.departments),
                              (SELECT count(*) FROM raw.products) \
                       """


def _contract_error(msg: str, *, strict: bool, exc: Exception | None = None) -> None:
    """Единая точка strict/non-strict обработки ошибок контракта.

    non-strict → warning и возврат (вызывающий код вернёт None);
    strict → ValueError (с chaining, если передано exc; без — как ветка
    "must be a JSON object"). Тексты сообщений сохраняются дословно.
    """
    if not strict:
        logger.warning('%s', msg)
        return None
    if exc is None:
        raise ValueError(msg)
    raise ValueError(msg) from exc


def load_contract(*, strict: bool = True) -> dict | None:
    """
    Читает Variable `instacart_last_batch`.

    strict=True:
        ошибка чтения/парсинга приводит к падению.
    strict=False:
        ошибка чтения/парсинга только логируется, возвращаем None.
    """
    try:
        value = Variable.get(BATCH_CONTRACT_VAR, default=None)
    except AirflowException as exc:
        _contract_error(
            f"Cannot read Airflow Variable '{BATCH_CONTRACT_VAR}': {exc}",
            strict=strict, exc=exc,
        )
        return None

    if value is None:
        return None

    if isinstance(value, dict):
        return value

    try:
        contract = json.loads(value)
    except json.JSONDecodeError as exc:
        _contract_error(
            f"Variable '{BATCH_CONTRACT_VAR}' is not valid JSON: {exc}",
            strict=strict, exc=exc,
        )
        return None

    if not isinstance(contract, dict):
        _contract_error(
            f"Variable '{BATCH_CONTRACT_VAR}' must be a JSON object",
            strict=strict,
        )
        return None

    return contract


def resolve_batch_num(params: dict, *, empty_hint: str) -> tuple[int, dict | None]:
    """Определяет batch_num (params-override или Variable) и возвращает контракт.

    Тексты warning/ValueError и порядок проверок — как в оригинале.
    """
    param_batch = params.get('batch_num')

    if param_batch not in (None, ''):
        batch_num = as_int(param_batch, 'params.batch_num')
        contract = load_contract(strict=False)

        if contract is not None and contract.get('batch_num') != batch_num:
            logger.warning(
                'params.batch_num=%s overrides contract batch_num=%s',
                batch_num,
                contract.get('batch_num'),
            )
    else:
        contract = load_contract(strict=True)

        if contract is None:
            raise ValueError(
                f"Variable '{BATCH_CONTRACT_VAR}' is empty. {empty_hint}"
            )

        batch_num = as_int(
            contract.get('batch_num'),
            f'{BATCH_CONTRACT_VAR}.batch_num',
        )

    validate_batch_num(batch_num)
    return batch_num, contract


def latest_success_log(hook: PostgresHook, batch_num: int):
    """Последняя success-строка raw.load_log для батча; ValueError, если её нет."""
    log_row = hook.get_first(LATEST_SUCCESS_LOAD_LOG_SQL, parameters=(batch_num,))

    if log_row is None:
        raise ValueError(
            f'No successful raw.load_log row for batch_num={batch_num} '
            "(operation='load_batch', status='success')"
        )
    return log_row


def reference_counts(hook: PostgresHook) -> None:
    """Без справочников отношения в тестах не имеют смысла."""
    ref_row = hook.get_first(REFERENCE_COUNTS_SQL)

    if ref_row is None or any(int(x or 0) == 0 for x in ref_row):
        raise ValueError(f'Reference tables are empty: {ref_row}')
