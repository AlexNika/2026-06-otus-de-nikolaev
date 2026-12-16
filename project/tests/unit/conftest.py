"""Общая настройка unit-тестов CI (TODO 5.1).

До первого импорта airflow выставляем изолированное окружение: AIRFLOW_HOME
во временном каталоге, unit-test mode, без examples. Тесты не зависят от
локальной инсталляции Airflow и не трогают её метаданные.

sys.path пополняется так же, как в контейнере airflow-worker:
- airflow/plugins — пакет _shared;
- корень project — namespace-пакет data (data/utils.py).
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT / 'airflow' / 'plugins'))
sys.path.insert(0, str(PROJECT_ROOT))

# Изоляция обязательна (не setdefault): реальный AIRFLOW_HOME хоста не должен
# влиять на тесты и не должен быть изменён ими.
os.environ['AIRFLOW_HOME'] = tempfile.mkdtemp(prefix='airflow_ci_unit_')
os.environ['AIRFLOW__CORE__UNIT_TEST_MODE'] = 'True'
os.environ['AIRFLOW__CORE__LOAD_EXAMPLES'] = 'False'
os.environ['AIRFLOW__CORE__DAGS_FOLDER'] = str(PROJECT_ROOT / 'airflow' / 'dags')
os.environ['AIRFLOW__CORE__PLUGINS_FOLDER'] = str(PROJECT_ROOT / 'airflow' / 'plugins')
os.environ['AIRFLOW__LOGGING__LOGGING_LEVEL'] = 'ERROR'
# Обязательные env без дефолтов в коде DAG-ов (контракт upstream).
os.environ.setdefault('DDS_UPSTREAM_DAG_IDS', 'instacart_transform_v2')
os.environ.setdefault('MARTS_UPSTREAM_DAG_IDS', 'instacart_dds_transform_v2')
