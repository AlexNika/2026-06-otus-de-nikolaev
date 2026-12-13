"""Общая конфигурация DAG-ов Instacart из переменных окружения."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

POSTGRES_CONN_ID = os.getenv('POSTGRES_CONN_ID', 'dwh_postgres')
BATCH_CONTRACT_VAR = 'instacart_last_batch'
NUM_BATCHES = int(os.getenv('NUM_BATCHES', '30'))
RAW_SCHEMA = 'raw'
REFERENCE_TABLES = ('aisles', 'departments', 'products')

DBT_EXECUTABLE = os.getenv('DBT_EXECUTABLE', 'dbt')
DBT_PROJECT_DIR = os.getenv('DBT_PROJECT_DIR', '/opt/dbt/instacart_dwh')
DBT_PROFILES_DIR = os.getenv('DBT_PROFILES_DIR', DBT_PROJECT_DIR)
DBT_TIMEOUT_SECONDS = int(os.getenv('DBT_TIMEOUT_SECONDS', '3600'))
DBT_THREADS = int(os.getenv('DBT_THREADS', '0'))

START_DATE = datetime(2026, 10, 1)

COMMON_DAG_ARGS = {
    'start_date': START_DATE,
    'catchup': False,
    'schedule': None,
    'max_active_runs': 1,
}


def make_default_args(
    *,
    owner: str = 'de-course',
    retries: int = 1,
    retry_delay: timedelta | None = timedelta(minutes=2),
) -> dict:
    """Единый default_args; retry_delay=None не добавляет ключ в словарь."""
    args: dict = {
        'owner': owner,
        'retries': retries,
    }
    if retry_delay is not None:
        args['retry_delay'] = retry_delay
    args['email_on_failure'] = False
    return args
