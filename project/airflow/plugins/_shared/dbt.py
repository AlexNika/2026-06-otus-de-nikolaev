"""Запуск dbt и проверки upstream-прогонов в control.dbt_runs."""

from __future__ import annotations

import json
import logging
import os
import shlex
import shutil
import subprocess
import time

from airflow.providers.postgres.hooks.postgres import PostgresHook

from _shared.config import (
    DBT_EXECUTABLE,
    DBT_PROFILES_DIR,
    DBT_PROJECT_DIR,
    DBT_THREADS,
    DBT_TIMEOUT_SECONDS,
    POSTGRES_CONN_ID,
)
from _shared.dq import persist_dq_results

logger = logging.getLogger(__name__)

UPSTREAM_DBT_RUN_SQL = """
                       SELECT dag_id, status
                       FROM control.dbt_runs
                       WHERE dag_id = ANY (%s)
                         AND batch_num = %s
                       ORDER BY COALESCE(finished_at, started_at) DESC NULLS LAST,
                                id DESC
                       LIMIT 1 \
                       """


def vars_json(dbt_vars: dict) -> str:
    """Строка --vars для dbt (одна и та же в run_dbt и в аудите dbt_command)."""
    return json.dumps(dbt_vars)


def selector_from_env(env_name: str, default: str) -> str:
    """Селектор dbt из env; пустая строка/пробелы → дефолт кода.

    docker compose с env_file экспортирует `KEY=` как пустую строку, поэтому
    os.getenv(name, default) вернул бы '' — пустой селектор молча отключал бы
    прогон/тесты (или ронял CLI на `--select --vars`). Нормализация симметрична
    DBT_FRESHNESS_SELECTOR: селектор нельзя молча отключить пустым .env.
    """
    return os.getenv(env_name, '').strip() or default


def load_dag_id_list(env_name: str) -> tuple[str, ...]:
    """Список dag_id из env: split(',') → strip() → отбросить пустые."""
    return tuple(
        part.strip()
        for part in os.getenv(env_name, '').split(',')
        if part.strip()
    )


def require_upstream_dag_ids(
        upstream_ids: tuple[str, ...],
        *,
        env_name: str,
        kind: str,
        example: str,
) -> tuple[str, ...]:
    """Список dag_id upstream-слоя из env; без него контракт не проверить."""
    if not upstream_ids:
        raise ValueError(
            f'{env_name} is not set. Add a comma-separated list of '
            f'upstream {kind} DAG ids to project/.env, e.g. '
            f"{env_name}='{example}', "
            'then recreate the Airflow containers.'
        )
    return upstream_ids


def latest_upstream_run(
        hook: PostgresHook,
        batch_num: int,
        upstream_dag_ids: tuple[str, ...],
) -> tuple[str, str]:
    """Самая свежая строка control.dbt_runs по любому upstream dag_id.

    Возвращает (dag_id-победитель, status). Список dag_id — только из env,
    без дефолта в коде.
    """
    row = hook.get_first(
        UPSTREAM_DBT_RUN_SQL,
        parameters=(list(upstream_dag_ids), batch_num),
    )

    if row is None:
        raise ValueError(
            f'No control.dbt_runs row found for upstream DAG ids '
            f'{list(upstream_dag_ids)} and batch_num={batch_num}.'
        )

    upstream_dag_id = str(row[0])
    upstream_status = str(row[1]).upper()

    if upstream_status != 'SUCCESS':
        raise ValueError(
            f'Latest {upstream_dag_id} run for batch_num={batch_num} '
            f'has status={upstream_status}, expected SUCCESS.'
        )

    return upstream_dag_id, upstream_status


def run_dbt(
        subcommand: str,
        selector: str,
        dbt_vars: dict,
        *,
        timeout_seconds: int = DBT_TIMEOUT_SECONDS,
        full_refresh: bool = False,
        require_selector: bool = False,
        dq_context: dict | None = None,
        target_path: str | None = None,
) -> dict:
    """
    Запускает dbt-команду в контейнере Airflow worker.

    Используется subprocess, чтобы:
    - явно контролировать returncode;
    - логировать stdout/stderr;
    - корректно падать при ошибке;
    - передавать --vars без shell-эскейпинга.

    dq_context (для dbt test/build): {'dag_id', 'run_id', 'batch_num', 'layer'} —
    после завершения процесса результаты каждого теста персистятся в
    control.dq_test_results (_shared/dq.py) ДО проверки returncode, чтобы
    провалы тестов (exit 1) тоже попадали в историю DQ.

    target_path — отдельный каталог артефактов dbt относительно project-dir
    (например 'target/<dag_id>'): параллельные ручные прогоны разных DAG-ов
    не перетирают run_results.json/manifest.json друг друга. Постоянный путь
    на DAG (не временный каталог) сохраняет partial parsing между его
    запусками. Персистенция DQ читает артефакты из того же каталога.
    """
    if not os.path.isdir(DBT_PROJECT_DIR):
        raise FileNotFoundError(f'DBT project directory not found: {DBT_PROJECT_DIR}')

    if require_selector and not selector.strip():
        raise ValueError('dbt selector is empty')

    executable = shutil.which(DBT_EXECUTABLE) or DBT_EXECUTABLE
    vars_json_value = vars_json(dbt_vars)

    # Подкоманда может быть многословной ('source freshness'):
    # shlex.split передаёт слова отдельными аргументами CLI.
    cmd = [executable, *shlex.split(subcommand)]

    if full_refresh:
        cmd.append('--full-refresh')

    # Селектор может содержать доп. флаги отбора dbt (например
    # 'tag:mart --exclude tag:mv_heavy'): shlex.split корректно разбирает
    # кавычки и пробелы, токены передаются как отдельные аргументы CLI.
    cmd += [
        '--project-dir', DBT_PROJECT_DIR,
        '--profiles-dir', DBT_PROFILES_DIR,
        '--select',
        *shlex.split(selector),
        '--vars', vars_json_value,
    ]

    if DBT_THREADS > 0:
        cmd += ['--threads', str(DBT_THREADS)]

    # Отдельный каталог артефактов на DAG — защита от гонки параллельных
    # ручных прогонов разных DAG-ов за общий target/run_results.json.
    if target_path:
        cmd += ['--target-path', target_path]

    env = os.environ.copy()
    env['DBT_PROFILES_DIR'] = DBT_PROFILES_DIR
    env.setdefault('DBT_USE_COLORS', '0')
    env.setdefault('DBT_SEND_ANONYMOUS_USAGE_STATS', '0')

    logger.info('Executing: %s', ' '.join(cmd))

    # Unix-время старта: run_results.json старше него — артефакт прошлого
    # прогона (dbt упал до записи), такие результаты не персистим.
    started_wall = time.time()

    try:
        completed = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout_seconds,
            check=False,
        )
    except FileNotFoundError as exc:
        raise RuntimeError(f'dbt executable not found: {DBT_EXECUTABLE!r}') from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f'dbt timed out after {timeout_seconds}s: {" ".join(cmd)}'
        ) from exc

    if completed.stdout:
        logger.info('dbt stdout:\n%s', _tail(completed.stdout))

    if completed.stderr:
        logger.info('dbt stderr:\n%s', _tail(completed.stderr))

    # Персистенция DQ (TODO 2.4) — до проверки returncode: провалы тестов
    # (exit 1) обязаны попасть в control.dq_test_results. Best-effort: ошибка
    # персистенции логируется, но не маскирует результат dbt (гейт качества —
    # returncode dbt test, а не запись истории).
    if dq_context is not None:
        try:
            persist_dq_results(
                PostgresHook(postgres_conn_id=POSTGRES_CONN_ID),
                dag_id=str(dq_context['dag_id']),
                run_id=str(dq_context['run_id']),
                batch_num=dq_context.get('batch_num'),
                default_layer=str(dq_context['layer']),
                min_mtime=started_wall,
                target_subdir=target_path or 'target',
            )
        except Exception:
            logger.exception(
                'Failed to persist DQ results to control.dq_test_results '
                '(dag_id=%s, run_id=%s)',
                dq_context.get('dag_id'), dq_context.get('run_id'),
            )

    if completed.returncode != 0:
        raise RuntimeError(
            f'dbt {subcommand} failed with exit code {completed.returncode}. '
            'See task logs.'
        )

    return {
        'command': ' '.join(cmd),
        'returncode': completed.returncode,
    }


def _tail(text: str | None, limit: int = 8000) -> str:
    """Возвращает хвост длинного текста для логов."""
    if not text:
        return ''
    if len(text) <= limit:
        return text
    return f'... tail truncated ...\n{text[-limit:]}'
