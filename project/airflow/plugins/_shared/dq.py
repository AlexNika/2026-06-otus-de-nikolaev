"""Персистенция результатов dbt-тестов в control.dq_test_results (TODO 2.4).

Парсит target/run_results.json (результаты) и target/manifest.json (имена
тестов, теги, привязанные модели/источники) после dbt test/build и пишет
построчную историю DQ. Вызывается из run_dbt (_shared/dbt.py) ДО проверки
returncode, чтобы провалы тестов (exit 1) тоже попадали в историю.

Идемпотентность: DELETE по (dag_id, run_id) + INSERT в одной транзакции —
ретрай задачи Airflow не плодит дубликаты строк. Если dbt упал ДО записи
run_results.json (например, ретрай после неудачной попытки), stale-guard
сохраняет строки предыдущей попытки — диагностика не теряется.
"""

from __future__ import annotations

import json
import logging
import os
import re
from datetime import datetime
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

from _shared.config import DBT_PROJECT_DIR

logger = logging.getLogger(__name__)

DQ_DELETE_SQL = """
DELETE FROM control.dq_test_results
WHERE dag_id = %s AND run_id = %s
"""

DQ_INSERT_SQL = """
INSERT INTO control.dq_test_results (
    dag_id,
    run_id,
    batch_num,
    layer,
    test_name,
    model_name,
    status,
    failures,
    execution_time_sec
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

# Приоритет слоёв при нескольких слоевых тегах у теста (кросс-слойные тесты).
_LAYER_PRIORITY = ('mart', 'dds', 'staging', 'raw')
_MODEL_SCHEMAS = {'staging', 'dds', 'mart'}
# Статусы dbt run_results; 'runtime error' нормализуется в 'error'.
_VALID_STATUSES = {'pass', 'fail', 'warn', 'error', 'skipped'}

# Тестируемая сущность в test_metadata.kwargs.model generic-теста:
# get_where_subquery(source('raw', 'products')) / ref('stg_products').
_TESTED_ENTITY_RE = re.compile(
    r"source\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)|ref\(\s*'([^']+)'\s*\)"
)


def build_dq_context(
    context: dict,
    *,
    batch_num: int | None,
    layer: str,
    default_dag_id: str,
) -> dict:
    """dq_context для run_dbt из контекста задачи Airflow (DRY по 3 DAG-ам).

    dag_id/run_id — через context.get с fallback, консистентно с
    _shared/audit.py (insert_dbt_run).
    """
    return {
        'dag_id': str(context.get('dag_id') or default_dag_id),
        'run_id': str(context.get('run_id') or 'unknown'),
        'batch_num': batch_num,
        'layer': layer,
    }


def _load_json(path: str) -> dict | None:
    """Читает JSON-артефакт dbt; при ошибке чтения — warning и None."""
    try:
        with open(path, encoding='utf-8') as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning('Cannot read dbt artifact %s: %s', path, exc)
        return None


def _test_parents(node: dict) -> list[str]:
    """Родители теста: attached_node (generic-тест) или depends_on (сингулярный)."""
    attached = node.get('attached_node')
    if attached:
        return [str(attached)]
    return list(node.get('depends_on', {}).get('nodes', []))


def _parent_info(parent_uid: str, manifest: dict) -> tuple[str, str] | None:
    """(layer, имя) родителя: source → ('raw', 'raw.orders'), модель → (схема, имя)."""
    if parent_uid.startswith('source.'):
        source = manifest.get('sources', {}).get(parent_uid)
        if source is None:
            return None
        return 'raw', f"{source.get('source_name', 'raw')}.{source.get('name', '')}"

    model = manifest.get('nodes', {}).get(parent_uid)
    if model is None:
        return None
    schema = model.get('schema')
    if schema in _MODEL_SCHEMAS:
        return str(schema), str(model.get('name', parent_uid))
    return None


def _test_layer(node: dict, manifest: dict, default_layer: str) -> str:
    """Слой теста: слоевый тег → единственный слой родителей → дефолт DAG-а."""
    tags = node.get('tags') or []
    for layer in _LAYER_PRIORITY:
        if layer in tags:
            return layer

    parent_layers = set()
    for parent_uid in _test_parents(node):
        info = _parent_info(parent_uid, manifest)
        if info is not None:
            parent_layers.add(info[0])

    if len(parent_layers) == 1:
        return parent_layers.pop()
    return default_layer


def _test_model_name(node: dict, manifest: dict) -> str | None:
    """Имя привязанной модели/источника; NULL у кросс-слойных тестов.

    У generic source-тестов attached_node = None (особенность dbt), а у
    relationships-теста два родителя (источник и цель). Тестируемая сущность
    извлекается из test_metadata.kwargs.model — иначе source_relationships
    молча оставались бы без model_name (асимметрия с model-relationships).
    """
    parents = _test_parents(node)
    if len(parents) == 1:
        info = _parent_info(parents[0], manifest)
        return info[1] if info is not None else None

    if len(parents) > 1 and not node.get('attached_node'):
        kwargs = (node.get('test_metadata') or {}).get('kwargs') or {}
        match = _TESTED_ENTITY_RE.search(str(kwargs.get('model', '')))
        if match is not None:
            if match.group(1) is not None:
                candidate = f'{match.group(1)}.{match.group(2)}'
            else:
                candidate = match.group(3)
            for parent_uid in parents:
                info = _parent_info(parent_uid, manifest)
                if info is not None and info[1] == candidate:
                    return candidate

    return None


def _normalize_status(status: Any) -> str:
    """Статус dbt → статус таблицы (CHECK-констрейнт); неизвестное → 'error'."""
    normalized = str(status).lower()
    if normalized == 'runtime error':
        return 'error'
    return normalized if normalized in _VALID_STATUSES else 'error'


def _is_stale(run_results: dict, path: str, min_mtime: float | None) -> bool:
    """Артефакт старше старта dbt-процесса (остался от предыдущего прогона).

    Основной источник — metadata.generated_at (ISO-8601 UTC): пишется самим
    dbt-процессом теми же часами, что и time.time(), без усечения mtime на
    файловых системах с секундной гранулярностью и рассинхрона bind-mount
    (WSL2/9p). Fallback — mtime с допуском 1 с (быстрый одиночный тест может
    отработать быстрее гранулярности mtime).
    """
    if min_mtime is None:
        return False

    generated_at = (run_results.get('metadata') or {}).get('generated_at')
    if generated_at:
        try:
            generated_ts = datetime.fromisoformat(
                str(generated_at).replace('Z', '+00:00')
            ).timestamp()
            return generated_ts < min_mtime
        except ValueError:
            logger.warning(
                'Cannot parse generated_at %r; falling back to mtime', generated_at
            )

    return os.path.getmtime(path) < min_mtime - 1.0


def parse_run_results(
    project_dir: str = DBT_PROJECT_DIR,
    *,
    default_layer: str,
    min_mtime: float | None = None,
    target_subdir: str = 'target',
) -> list[dict]:
    """Строки DQ-результатов из run_results.json (только test-ноды).

    target_subdir — каталог артефактов относительно project_dir ('target'
    или 'target/<dag_id>' при per-DAG --target-path в run_dbt).
    min_mtime — unix-время старта dbt-процесса: артефакт старше него остался
    от предыдущего прогона (dbt упал до записи результатов) и игнорируется,
    чтобы не персистить чужие/устаревшие результаты.
    """
    target_dir = os.path.join(project_dir, target_subdir)
    run_results_path = os.path.join(target_dir, 'run_results.json')

    if not os.path.isfile(run_results_path):
        logger.warning('run_results.json not found: %s', run_results_path)
        return []

    run_results = _load_json(run_results_path)
    if run_results is None:
        return []

    if _is_stale(run_results, run_results_path, min_mtime):
        logger.warning(
            'run_results.json is stale (older than dbt process start): %s',
            run_results_path,
        )
        return []

    manifest = _load_json(os.path.join(target_dir, 'manifest.json')) or {}

    rows: list[dict] = []
    for result in run_results.get('results', []):
        unique_id = str(result.get('unique_id', ''))
        if not unique_id.startswith('test.'):
            continue
        node = manifest.get('nodes', {}).get(unique_id) or {}
        rows.append({
            'test_name': str(node.get('name') or unique_id),
            'model_name': _test_model_name(node, manifest),
            'layer': _test_layer(node, manifest, default_layer),
            'status': _normalize_status(result.get('status')),
            'failures': result.get('failures'),
            'execution_time_sec': result.get('execution_time'),
        })

    return rows


def persist_dq_results(
    hook: PostgresHook,
    *,
    dag_id: str,
    run_id: str,
    batch_num: int | None,
    default_layer: str,
    project_dir: str = DBT_PROJECT_DIR,
    min_mtime: float | None = None,
    target_subdir: str = 'target',
) -> int:
    """Пишет построчные результаты тестов в control.dq_test_results.

    Возвращает число записанных строк. checked_at проставляется DDL DEFAULT
    now(). DELETE + INSERT — одна транзакция (идемпотентность ретраев).
    """
    rows = parse_run_results(
        project_dir,
        default_layer=default_layer,
        min_mtime=min_mtime,
        target_subdir=target_subdir,
    )
    if not rows:
        return 0

    values = [
        (
            dag_id,
            run_id,
            batch_num,
            row['layer'],
            row['test_name'],
            row['model_name'],
            row['status'],
            row['failures'],
            row['execution_time_sec'],
        )
        for row in rows
    ]

    conn = hook.get_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute(DQ_DELETE_SQL, (dag_id, run_id))
            # executemany — DB-API, совместим с psycopg3 (provider-postgres 7.x);
            # psycopg2.extras.execute_values с psycopg3-соединением не работает.
            cursor.executemany(DQ_INSERT_SQL, values)
        conn.commit()
    except Exception:
        # noinspection PyUnresolvedReferences
        # rollback есть у psycopg3-соединения (provider-postgres 7.x);
        # стаб airflow CompatConnection его не декларирует.
        conn.rollback()
        raise
    finally:
        conn.close()

    logger.info(
        'Persisted %s DQ test results (dag_id=%s, run_id=%s, batch_num=%s)',
        len(values), dag_id, run_id, batch_num,
    )
    return len(values)
