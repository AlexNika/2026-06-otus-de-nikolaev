"""Генерация тестового .env из .env.example для compose-валидации в CI (TODO 5.1).

docker compose config требует непустые значения для переменных с синтаксисом
`${VAR:?...}` (FERNET_KEY, AIRFLOW__API_AUTH__JWT_SECRET). Скрипт заполняет
пустые значения .env.example детерминированными dummy-значениями и пишет
project/.env. Секреты не используются — файл нужен только для проверки
синтаксиса compose-манифестов, не для запуска стека.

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

# Детерминированные dummy-значения: численные env compose интерполирует
# в user/порты/таймауты — строки вида 'ci_dummy' там недопустимы.
_DUMMY_OVERRIDES = {
    'AIRFLOW_UID': '50000',
    'AIRFLOW_GID': '0',
    'NUM_BATCHES': '30',
    'DBT_THREADS': '2',
    'GRAFANA_PORT': '3000',
    'PROMETHEUS_PORT': '9090',
    'ALERTMANAGER_PORT': '9093',
    'JAVA_APP_PORT': '8181',
}
_DUMMY_DEFAULT = 'ci_dummy_value'
# Порты с дефолтами `${VAR:-port}` в compose: пустое значение из .env.example
# нельзя заполнять строкой — она переопределит дефолт и сломает hostPort.
_DUMMY_PORT = '18080'


def main() -> int:
    if TARGET.exists():
        print(f'{TARGET} уже существует — не перезаписываю (CI-скрипт рассчитан на чистый checkout).')
        return 1
    if not EXAMPLE.is_file():
        print(f'Не найден {EXAMPLE}')
        return 1

    lines: list[str] = [
        '# АВТОМАТИЧЕСКИ СГЕНЕРИРОВАН для compose-валидации CI (scripts/ci_env_from_example.py).',
        '# Dummy-значения, НЕ для запуска стека.',
    ]
    for raw_line in EXAMPLE.read_text(encoding='utf-8').splitlines():
        match = _ENV_LINE.match(raw_line)
        if match is None:
            lines.append(raw_line)  # комментарии и пустые строки как есть
            continue
        key, value = match.groups()
        stripped = value.strip()
        if not stripped or stripped.startswith('#'):
            if key in _DUMMY_OVERRIDES:
                dummy = _DUMMY_OVERRIDES[key]
            elif key.endswith('_PORT'):
                dummy = _DUMMY_PORT
            else:
                dummy = _DUMMY_DEFAULT
            lines.append(f'{key}={dummy}')
        else:
            lines.append(raw_line)

    TARGET.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    print(f'Сгенерирован {TARGET} ({len(lines)} строк)')
    return 0


if __name__ == '__main__':
    sys.exit(main())