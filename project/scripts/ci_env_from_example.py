"""Генерация тестового .env из .env.example для compose-валидации в CI (TODO 5.1).

Заполняются ТОЛЬКО переменные, которые интерполирует сам docker compose
при разборе манифестов (ревью 16.12, P2#4):
- обязательные `${VAR:?...}` (FERNET_KEY, AIRFLOW__API_AUTH__JWT_SECRET) —
  без них `compose config` падает;
- численные поля YAML: `user: "${AIRFLOW_UID}:${AIRFLOW_GID}"` и
  `ports: "${VAR_PORT:-...}:..."` — строковый dummy сломал бы hostPort/user.

Остальные пустые значения остаются пустыми (`KEY=`): это runtime-переменные
контейнеров (таймауты, селекторы, интервалы), для `compose config --quiet`
они не важны, а подстановка строковых dummy в численные runtime-env была бы
тихой миной при случайном переиспользовании файла. Секреты не используются —
файл нужен только для проверки синтаксиса compose-манифестов, не для запуска
стека.

Безопасность: существующий .env НЕ перезаписывается (защита локального
окружения разработчика); в CI .env отсутствует (gitignored).

Запуск из project/:  python scripts/ci_env_from_example.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = PROJECT_ROOT / '.env.example'
TARGET = PROJECT_ROOT / '.env'

# KEY= значение (опционально с inline-комментарием). Пустое значение или
# значение, начинающееся с '#', считается незаполненным.
_ENV_LINE = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*)=(.*)$')

# Обязательные `${VAR:?...}` в docker-compose-airflow.yaml.
_REQUIRED_KEYS = {'FERNET_KEY', 'AIRFLOW__API_AUTH__JWT_SECRET'}
# Численные интерполяции compose (user:, ports:). Порты с дефолтами
# `${VAR:-port}` нельзя заполнять строкой — она переопределит дефолт.
_NUMERIC_OVERRIDES = {
    'AIRFLOW_UID': '50000',
    'AIRFLOW_GID': '0',
    'GRAFANA_PORT': '3000',
    'PROMETHEUS_PORT': '9090',
    'ALERTMANAGER_PORT': '9093',
    'JAVA_APP_PORT': '8181',
}
_DUMMY_PORT = '18080'
_DUMMY_SECRET = 'ci_dummy_value'


def main() -> int:
    if TARGET.exists():
        print(f'{TARGET} уже существует — не перезаписываю (CI-скрипт рассчитан на чистый checkout).')
        return 1
    if not EXAMPLE.is_file():
        print(f'Не найден {EXAMPLE}')
        return 1

    lines: list[str] = [
        '# АВТОМАТИЧЕСКИ СГЕНЕРИРОВАН для compose-валидации CI (scripts/ci_env_from_example.py).',
        '# Заполнены только интерполируемые compose переменные; НЕ для запуска стека.',
    ]
    for raw_line in EXAMPLE.read_text(encoding='utf-8').splitlines():
        match = _ENV_LINE.match(raw_line)
        if match is None:
            lines.append(raw_line)  # комментарии и пустые строки как есть
            continue
        key, value = match.groups()
        stripped = value.strip()
        if not stripped or stripped.startswith('#'):
            if key in _NUMERIC_OVERRIDES:
                lines.append(f'{key}={_NUMERIC_OVERRIDES[key]}')
            elif key.endswith('_PORT'):
                lines.append(f'{key}={_DUMMY_PORT}')
            elif key in _REQUIRED_KEYS:
                lines.append(f'{key}={_DUMMY_SECRET}')
            else:
                lines.append(f'{key}=')  # runtime-env: для config не важен
        else:
            lines.append(raw_line)

    TARGET.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    print(f'Сгенерирован {TARGET} ({len(lines)} строк)')
    return 0


if __name__ == '__main__':
    sys.exit(main())
