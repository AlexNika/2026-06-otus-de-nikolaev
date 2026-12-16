"""
DAG: instacart_batch_load_v2
============================
Рефакторинг-клон `instacart_batch_load`: логика, _journal и результаты идентичны,
отличается только `dag_id`. Единственное внутреннее отличие реализации — подготовка
CSV для COPY делается потоковым `csv` (один проход) вместо pandas; на текущих данных
выход байт-в-байт тот же (см. _prepare_copy_csv).

Назначение: Инкрементальная загрузка батчей из MinIO в raw слой PostgreSQL.

Один запуск = ОДИН батч. Номер батча (0-29) задаётся параметром `params.batch_num`
(в UI: Trigger DAG w/ config → {"batch_num": N}; через CLI: -c '{"batch_num": N}').

СТРАТЕГИЯ ИДЕМПОТЕНТНОСТИ:
--------------------------
1. Справочники (aisles, departments, products):
   - Проверяем count в КАЖДОЙ из трёх таблиц raw
   - Если во всех есть данные → skip (справочники статичны)
   - Иначе TRUNCATE всех трёх + полная загрузка из reference/

2. Батчи (orders, order_products):
   - Перед загрузкой батча N: DELETE ... WHERE _batch_num = N
     (сначала дочерняя order_products, затем orders)
   - Затем COPY новых данных с _batch_num = N

АТОМАРНОСТЬ:
------------
Весь батч (DELETE x2 + COPY x2 + INSERT в raw.load_log) пишется ОДНОЙ
транзакцией с единственным commit; при любой ошибке — rollback, состояние
«половина батча» невозможно. Скачивание из MinIO и подготовка CSV выполняются
СТРОГО ДО открытия транзакции, поэтому сетевой сбой больше не оставляет батч
удалённым. Для справочников так же одна транзакция: TRUNCATE x3 + COPY x3
(TRUNCATE транзакционен — при откате таблицы возвращаются в прежнее состояние).

ЖУРНАЛ ЗАГРУЗОК raw.load_log:
-----------------------------
Каждый прогон задачи пишет строку в raw.load_log:
- status='success' — внутри той же транзакции, что и данные (лог и данные
  атомарны: нет строки журнала без данных и наоборот);
- status='failed' — best-effort отдельным соединением после rollback, с
  error_message (ошибка записи журнала не маскирует основную ошибку);
- status='skipped' — справочники уже заполнены, загрузка пропущена.
operation='load_reference' → batch_num IS NULL; operation='load_batch' →
batch_num 0-29, счётчики загруженных и удалённых строк, полное время задачи
(включая S3 и подготовку CSV) в duration_seconds. Журнал пишется из Airflow и
источником для dbt НЕ является.

КОНТРАКТ С DOWNSTREAM (Airflow Variable):
-----------------------------------------
Последняя задача publish_batch_contract пишет Variable `instacart_last_batch`:
{"batch_num", "loaded_at" (UTC, ISO-8601), "dag_run_id",
 "rows_loaded": {"orders", "order_products"}}.
- rows_loaded — count(*) из raw.* ПОСЛЕ commit, т.е. значения, подтверждённые
  check_data_quality, а не число строк в CSV;
- семантика last-write-wins: Variable описывает ПОСЛЕДНИЙ успешно загруженный
  батч, а не максимальный номер;
- публикуется только на успехе: при падении загрузки или DQ задача уходит в
  upstream_failed, и контракт остаётся от предыдущего подтверждённого батча;
- отсутствие Variable означает «ни один батч не подтверждён»;
- Variable НЕ источник правды: источник — raw.* и raw.load_log. Потребитель
  (DAG instacart_transform) обязан сверять контракт с raw.load_log и учитывать
  loaded_at (контракт может устареть, TTL у Variable нет).
Чтение: Variable.get('instacart_last_batch', deserialize_json=True).

АРХИТЕКТУРА:
------------
MinIO (reference/ + batches/batch_NN/)
  → Airflow (download_fileobj → подготовка CSV (streaming csv) → одна транзакция DELETE/COPY)
  → PostgreSQL (raw.*)
  → Airflow Variable (контракт для downstream)

Конфигурация — только переменные окружения контейнера (project/.env через env_file):
BUCKET_NAME, MINIO_CONN_ID, POSTGRES_CONN_ID. Подключения Airflow: `minio_s3` (aws),
`dwh_postgres` (postgres).

AUTHOR: Alexander
PROJECT: OTUS DE-2026-06 Project work
DATE: October 2026
"""

import csv
import json
import logging
import os
import shutil
import tempfile
import time
import warnings
from contextlib import contextmanager
from datetime import datetime, UTC
from typing import Any, NamedTuple

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, Variable, dag, task

from _shared.config import (
    BATCH_CONTRACT_VAR,
    COMMON_DAG_ARGS,
    NUM_BATCHES,
    POSTGRES_CONN_ID,
    RAW_SCHEMA,
    REFERENCE_TABLES,
    make_default_args,
)
from _shared.utils import validate_batch_num

logger = logging.getLogger(__name__)


@contextmanager
def _quiet_provider_deprecation():
    """apache-airflow-providers-amazon сам вызывает deprecated ProvidersManager.hooks.

    Task-runner сбрасывает warnings-фильтры после импорта DAG и логирует warnings
    через structlog в обход logging-фильтров, поэтому глушим точечно в месте вызова.
    """
    # noinspection PyTypeChecker
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        yield

BUCKET_NAME = os.getenv('BUCKET_NAME', 'instacart-bucket')
MINIO_CONN_ID = os.getenv('MINIO_CONN_ID', 'minio_s3')
REFERENCE_FILES = {
    table: f'reference/{table}.csv'
    for table in REFERENCE_TABLES
}

default_args = make_default_args(owner='airflow')


def _utcnow() -> datetime:
    """Naive UTC — та же конвенция, что и у _load_dt в raw-таблицах."""
    return datetime.now(UTC).replace(tzinfo=None)


class _TaskTimer(NamedTuple):
    """Отметка старта задачи: wall-clock (для журнала) + monotonic (для длительности).

    Порядок снятия — сначала wall, затем monotonic (как в оригинале). Поле `mono`
    без ведущего подчёркивания: typing.NamedTuple запрещает имена полей с '_'.
    """
    started_at: datetime          # naive UTC, как _utcnow()
    mono: float

    @classmethod
    def start(cls) -> '_TaskTimer':
        return cls(_utcnow(), time.monotonic())

    def elapsed(self) -> float:
        return round(time.monotonic() - self.mono, 3)


def _download_s3_object(s3_hook: S3Hook, key: str, target_dir: str) -> str:
    """Скачать объект S3 в target_dir/<basename> и вернуть локальный путь (str).

    Напрямую через boto3-клиент: семантика S3Hook.download_file(local_path=...)
    различается между версиями провайдера (файл vs директория, None vs str).
    """
    local_path: str = os.path.join(target_dir, os.path.basename(key))
    with _quiet_provider_deprecation():
        with open(local_path, 'wb') as fh:
            s3_hook.get_conn().download_fileobj(Bucket=BUCKET_NAME, Key=key, Fileobj=fh)
    return local_path


class _PreparedTable(NamedTuple):
    csv_path: str
    columns: list[str]
    row_count: int


def _prepare_copy_csv(s3_hook: S3Hook, *, table: str, s3_key: str, tmp_dir: str,
                      extra_columns: dict[str, str]) -> _PreparedTable:
    """Скачать объект S3 и одним потоковым проходом собрать CSV для COPY.

    Поля копируются как есть: csv.QUOTE_MINIMAL + lineterminator='\\n' дают тот же
    текст, что и pandas.to_csv(index=False, header=False); пустое поле = NULL.
    В отличие от pandas значения НЕ нормализуются (float→Int64 не делается): если
    в источнике вдруг окажется '3.0' для INTEGER-колонки, COPY упадёт явно;
    data/data_preparation.py пишет Int64, поэтому на текущих данных расхождения нет.
    Порядок колонок = порядок заголовка исходного файла + порядок extra_columns.
    """
    raw_path = _download_s3_object(s3_hook, s3_key, tmp_dir)
    csv_path = os.path.join(tmp_dir, f'{table}_copy.csv')
    suffix = list(extra_columns.values())
    rows = 0
    with open(raw_path, newline='', encoding='utf-8') as src, \
         open(csv_path, 'w', newline='', encoding='utf-8') as dst:
        reader = csv.reader(src)
        writer = csv.writer(dst, lineterminator='\n')   # '\n' обязательно!
        header = next(reader)
        for row in reader:
            writer.writerow(row + suffix)
            rows += 1
    return _PreparedTable(csv_path, [*header, *extra_columns], rows)


def _copy_csv_into(cur, table: str, columns: list[str], csv_path: str) -> None:
    """COPY FROM STDIN в уже открытой транзакции, driver-agnostic.

    Провайдер в Dockerfile не запинен, поэтому psycopg2 (copy_expert) и
    psycopg3 (cursor.copy) определяем duck-typing'ом. В обеих ветках поток
    бинарный: psycopg3 copy.write() типизирован под буфер, а сервер декодирует
    поток по client_encoding (UTF8).
    """
    sql = f'COPY {RAW_SCHEMA}.{table} ({", ".join(columns)}) FROM STDIN WITH (FORMAT csv)'
    if hasattr(cur, 'copy_expert'):                    # psycopg2
        with open(csv_path, 'rb') as fh:
            cur.copy_expert(sql, fh)
    else:                                              # psycopg3
        with cur.copy(sql) as cp:
            with open(csv_path, 'rb') as fh:
                while chunk := fh.read(1 << 20):
                    cp.write(chunk)


def _open_transaction(pg_hook: PostgresHook) -> Any:
    """Соединение с ЯВНО выключенным autocommit — иначе атомарность ломается молча.

    get_conn() в type-hints провайдера отдаёт CompatConnection (обёртка над
    произвольным DBAPI), фактическое соединение драйвера (psycopg2/psycopg3)
    имеет autocommit/rollback/cursor — поэтому работаем с ним как с Any.
    """
    conn: Any = pg_hook.get_conn()
    conn.autocommit = False
    logger.info('DBAPI driver: %s', type(conn).__module__)
    return conn


def _write_load_log(cur, *, operation: str, status: str, batch_num: int | None = None,
                    orders_loaded: int | None = None, order_products_loaded: int | None = None,
                    deleted_orders: int | None = None, deleted_order_products: int | None = None,
                    started_at: datetime, finished_at: datetime, duration_seconds: float,
                    error_message: str | None = None) -> None:
    """INSERT строки журнала в raw.load_log (в транзакции курсора cur)."""
    cur.execute(
        f'INSERT INTO {RAW_SCHEMA}.load_log (batch_num, operation, status, orders_loaded, '
        f'order_products_loaded, deleted_orders, deleted_order_products, duration_seconds, '
        f'started_at, finished_at, error_message) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
        (batch_num, operation, status, orders_loaded, order_products_loaded, deleted_orders,
         deleted_order_products, duration_seconds, started_at, finished_at, error_message),
    )


def _log_load(cur, timer: _TaskTimer, *, operation: str, status: str, **fields) -> None:
    """Записать success/skipped-строку журнала; finished_at/duration — в момент вызова.

    Вызывается последним оператором внутри транзакционного блока (после COPY, до
    commit) — тот же момент измерения, что и в оригинале.
    """
    _write_load_log(cur, operation=operation, status=status, started_at=timer.started_at,
                    finished_at=_utcnow(), duration_seconds=timer.elapsed(), **fields)


def _write_failure_log(**fields) -> None:
    """Best-effort запись status='failed': отдельное соединение, ошибки глушим,
    чтобы не затмить исходное исключение (оно пробрасывается вызывающим кодом)."""
    try:
        conn = _open_transaction(PostgresHook(postgres_conn_id=POSTGRES_CONN_ID))
        try:
            with conn.cursor() as cur:
                _write_load_log(cur, status='failed', **fields)
            conn.commit()
        finally:
            conn.close()
    except Exception:      # noqa: BLE001 — намеренно: best-effort, см. docstring
        logger.exception('Не удалось записать failed-строку в %s.load_log', RAW_SCHEMA)


@contextmanager
def _load_transaction(pg_hook: PostgresHook, *, operation: str, batch_num: int | None,
                      timer: _TaskTimer):
    """Транзакция загрузки: commit на успехе, rollback + failed-строка на ошибке.

    Убирает дубль `except → rollback → _write_failure_log → raise` и
    `finally: conn.close()` в задачах. `_open_transaction()` вызывается ВНЕ try
    (инвариант): сбой получения соединения не должен пытаться писать failed-строку.
    commit — внутри try, как в оригинале.
    """
    conn = _open_transaction(pg_hook)      # ВНЕ try — инвариант
    try:
        with conn.cursor() as cur:
            yield cur
        conn.commit()                      # внутри try — как сейчас
    except Exception as exc:
        conn.rollback()
        _write_failure_log(operation=operation, batch_num=batch_num,
                           started_at=timer.started_at, finished_at=_utcnow(),
                           duration_seconds=timer.elapsed(),
                           error_message=f'{type(exc).__name__}: {exc}'[:2000])
        raise
    finally:
        conn.close()


def _ensure_raw_tables(pg_hook: PostgresHook, tables: list[str]) -> None:
    """Guard: таблицы raw должны быть созданы scripts/init.sql, загрузка их не создаёт."""
    rows = pg_hook.get_records(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = %s AND table_name = ANY(%s)",
        parameters=(RAW_SCHEMA, list(tables)))
    found = {r[0] for r in rows}
    missing = [t for t in tables if t not in found]     # порядок списка tables сохраняется
    if missing:
        raise RuntimeError(f"Нет таблиц {missing} в схеме '{RAW_SCHEMA}'. Примените scripts/init.sql")


@task
def load_reference_data() -> dict:
    """
    Load static reference data (aisles, departments, products) from MinIO.

    Idempotency: skip only if ALL three tables are non-empty; otherwise
    TRUNCATE all three and reload — atomically, in a single transaction
    (TRUNCATE is transactional, so a mid-way failure restores old data).

    CSV готовится потоково (streaming csv), значения не нормализуются —
    см. _prepare_copy_csv.
    """
    timer = _TaskTimer.start()

    s3_hook = S3Hook(aws_conn_id=MINIO_CONN_ID)
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    _ensure_raw_tables(pg_hook, [*REFERENCE_FILES, 'load_log'])

    counts_sql = 'SELECT ' + ', '.join(
        f'(SELECT count(*) FROM {RAW_SCHEMA}.{t})' for t in REFERENCE_FILES)
    counts = dict(zip(REFERENCE_FILES, pg_hook.get_first(counts_sql), strict=True))
    if all(c > 0 for c in counts.values()):
        with _load_transaction(pg_hook, operation='load_reference',
                               batch_num=None, timer=timer) as cur:
            _log_load(cur, timer, operation='load_reference', status='skipped')
        return {'status': 'skipped', 'counts': counts}

    load_dt = _utcnow()
    prepared: dict[str, _PreparedTable] = {}
    loaded_counts: dict[str, int] = {}

    tmp_dir = tempfile.mkdtemp(prefix='instacart_ref_')
    try:
        # Весь сетевой I/O и подготовка CSV — СТРОГО до открытия транзакции:
        # TRUNCATE держит ACCESS EXCLUSIVE, сеть внутри него недопустима.
        for table_name, s3_key in REFERENCE_FILES.items():
            prepared[table_name] = _prepare_copy_csv(
                s3_hook, table=table_name, s3_key=s3_key, tmp_dir=tmp_dir,
                extra_columns={'_file_name': s3_key, '_load_dt': str(load_dt)})
            loaded_counts[table_name] = prepared[table_name].row_count

        truncate_targets = ', '.join(f'{RAW_SCHEMA}.{t}' for t in REFERENCE_FILES)
        with _load_transaction(pg_hook, operation='load_reference',
                               batch_num=None, timer=timer) as cur:
            cur.execute(f'TRUNCATE TABLE {truncate_targets}')
            for table_name, prep in prepared.items():
                _copy_csv_into(cur, table_name, prep.columns, prep.csv_path)
            _log_load(cur, timer, operation='load_reference', status='success')
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    return {'status': 'loaded', 'counts': loaded_counts}


@task
def load_batch(batch_num: int | str) -> dict:
    """
    Load ONE batch from MinIO to raw schema with per-batch idempotency.

    Idempotency: DELETE FROM raw.order_products/raw.orders WHERE _batch_num = N,
    then COPY new data — all in ONE transaction together with the raw.load_log
    row, so a failure rolls the batch back to its previous state.

    CSV готовится потоково (streaming csv), значения не нормализуются —
    см. _prepare_copy_csv.
    """
    timer = _TaskTimer.start()

    batch_num = int(batch_num)
    validate_batch_num(batch_num)

    s3_hook = S3Hook(aws_conn_id=MINIO_CONN_ID)
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    _ensure_raw_tables(pg_hook, ['orders', 'order_products', 'load_log'])

    batch_dir = f'batch_{batch_num:02d}'
    orders_key = f'batches/{batch_dir}/orders.csv'
    op_key = f'batches/{batch_dir}/order_products.csv'

    with _quiet_provider_deprecation():
        orders_exists = s3_hook.check_for_key(key=orders_key, bucket_name=BUCKET_NAME)
        op_exists = s3_hook.check_for_key(key=op_key, bucket_name=BUCKET_NAME)
    if not orders_exists:
        raise FileNotFoundError(f"Orders file not found: s3://{BUCKET_NAME}/{orders_key}")
    if not op_exists:
        raise FileNotFoundError(f"Order products file not found: s3://{BUCKET_NAME}/{op_key}")

    load_dt = _utcnow()
    prepared: dict[str, _PreparedTable] = {}
    loaded_counts: dict[str, int] = {}

    tmp_dir = tempfile.mkdtemp(prefix=f'instacart_batch_{batch_num:02d}_')
    try:
        # Скачивание и подготовка CSV — ДО транзакции: сетевой сбой не должен оставлять
        # батч удалённым (старый код делал DELETE до скачивания — окно потери данных).
        for table_name, s3_key in {'orders': orders_key, 'order_products': op_key}.items():
            phase = time.monotonic()
            prepared[table_name] = _prepare_copy_csv(
                s3_hook, table=table_name, s3_key=s3_key, tmp_dir=tmp_dir,
                extra_columns={'_batch_num': str(batch_num), '_file_name': s3_key,
                               '_load_dt': str(load_dt)})
            loaded_counts[table_name] = prepared[table_name].row_count
            logger.info('batch %s phase download+prepare[%s]: %.3fs',
                        batch_num, table_name, time.monotonic() - phase)

        # Явный result собирается ВНУТРИ транзакционного блока (никаких «протекающих»
        # переменных наружу); ключи/порядок/значения — как в оригинале.
        result: dict[str, Any] = {}
        with _load_transaction(pg_hook, operation='load_batch',
                               batch_num=batch_num, timer=timer) as cur:
            # IDEMPOTENCY: сначала дочерняя таблица, затем родительская.
            # Счётчики удалённых строк — из rowcount (без лишнего count(*)).
            phase = time.monotonic()
            cur.execute(
                f'DELETE FROM {RAW_SCHEMA}.order_products WHERE _batch_num = %s',
                (batch_num,),
            )
            deleted_op = cur.rowcount if cur.rowcount >= 0 else None
            cur.execute(
                f'DELETE FROM {RAW_SCHEMA}.orders WHERE _batch_num = %s',
                (batch_num,),
            )
            deleted_orders = cur.rowcount if cur.rowcount >= 0 else None
            logger.info('batch %s phase delete: %.3fs', batch_num, time.monotonic() - phase)
            logger.info(
                'batch %s: deleted %s order_products, %s orders',
                batch_num, deleted_op, deleted_orders,
            )

            orders_prep = prepared['orders']
            phase = time.monotonic()
            _copy_csv_into(cur, 'orders', orders_prep.columns, orders_prep.csv_path)
            logger.info('batch %s phase copy[orders]: %.3fs',
                        batch_num, time.monotonic() - phase)

            op_prep = prepared['order_products']
            phase = time.monotonic()
            _copy_csv_into(cur, 'order_products', op_prep.columns, op_prep.csv_path)
            logger.info('batch %s phase copy[order_products]: %.3fs',
                        batch_num, time.monotonic() - phase)

            result = {
                'batch_num': batch_num,
                'orders_loaded': loaded_counts['orders'],
                'order_products_loaded': loaded_counts['order_products'],
                'deleted_orders': deleted_orders,
                'deleted_order_products': deleted_op,
                'duration_seconds': timer.elapsed(),
                'status': 'success',
            }
            _log_load(cur, timer, operation='load_batch', status='success',
                      batch_num=batch_num,
                      orders_loaded=loaded_counts['orders'],
                      order_products_loaded=loaded_counts['order_products'],
                      deleted_orders=deleted_orders,
                      deleted_order_products=deleted_op)
            commit_phase = time.monotonic()
        logger.info('batch %s phase commit: %.3fs', batch_num, time.monotonic() - commit_phase)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    return result


@task
def check_data_quality(batch_result: dict) -> dict:
    """Verify loaded data integrity against what load_batch reported,
    including the raw.load_log success row (metrics were really persisted)."""
    batch_num = int(batch_result['batch_num'])
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    batch_sql = ', '.join([
        f'(SELECT count(*) FROM {RAW_SCHEMA}.orders WHERE _batch_num = %s)',
        f'(SELECT count(*) FROM {RAW_SCHEMA}.order_products WHERE _batch_num = %s)',
        f'(SELECT count(DISTINCT user_id) FROM {RAW_SCHEMA}.orders WHERE _batch_num = %s)',
        f'(SELECT count(DISTINCT product_id) FROM {RAW_SCHEMA}.order_products WHERE _batch_num = %s)',
    ])
    ref_sql = ', '.join(f'(SELECT count(*) FROM {RAW_SCHEMA}.{t})' for t in REFERENCE_FILES)
    row = pg_hook.get_first(f'SELECT {batch_sql}, {ref_sql}', parameters=(batch_num,) * 4)
    orders_count, op_count, unique_users, unique_products = row[:4]
    reference = dict(zip(REFERENCE_FILES, row[4:], strict=True))

    quality_report = {
        'batch_num': batch_num,
        'orders_count': orders_count,
        'order_products_count': op_count,
        'unique_users': unique_users,
        'unique_products': unique_products,
        'deleted_orders': batch_result.get('deleted_orders'),
        'deleted_order_products': batch_result.get('deleted_order_products'),
        'duration_seconds': batch_result.get('duration_seconds'),
        'reference': reference,
    }

    def _require_count(name: str, db_value: int, loaded: int) -> None:
        if db_value != loaded:
            raise ValueError(f'{name} count mismatch for batch {batch_num}: '
                             f'db={db_value}, loaded={loaded}')

    _require_count('orders', orders_count, batch_result['orders_loaded'])
    _require_count('order_products', op_count, batch_result['order_products_loaded'])

    if not all(reference.values()):
        raise ValueError(f"Reference data incomplete: {quality_report['reference']}")

    # Проверка журнала: метрики не только возвращены в XCom, но и реально
    # записаны в raw.load_log в той же транзакции, что и данные.
    log_row = pg_hook.get_first(
        f"SELECT orders_loaded, order_products_loaded FROM {RAW_SCHEMA}.load_log "
        f"WHERE batch_num = %s AND operation = 'load_batch' AND status = 'success' "
        f"ORDER BY id DESC LIMIT 1",
        parameters=(batch_num,),
    )
    if log_row is None:
        raise ValueError(f"No success row in {RAW_SCHEMA}.load_log for batch {batch_num}")
    if log_row[0] != batch_result['orders_loaded'] or log_row[1] != batch_result['order_products_loaded']:
        raise ValueError(
            f"load_log mismatch for batch {batch_num}: "
            f"log=({log_row[0]}, {log_row[1]}), xcom=({batch_result['orders_loaded']}, "
            f"{batch_result['order_products_loaded']})"
        )

    return quality_report


@task
def publish_batch_contract(quality_report: dict, **context) -> dict:
    """Publish the downstream contract into Airflow Variable `instacart_last_batch`.

    Last-write-wins: the Variable always describes the LAST successfully
    verified batch, even if its number is lower than the previous one.
    Row counts come from the DQ report (count(*) against raw.* after commit),
    not from the CSV row count, so the contract never overstates what is in Postgres.

    Not transactional with Postgres by design: the batch is already committed,
    so a failure here only means "contract is stale" — clear and re-run the task.
    """
    contract = {
        'batch_num': int(quality_report['batch_num']),
        'loaded_at': _utcnow().isoformat(timespec='seconds') + 'Z',
        'dag_run_id': context['run_id'],
        'rows_loaded': {
            'orders': quality_report['orders_count'],
            'order_products': quality_report['order_products_count'],
        },
    }
    previous = Variable.get(BATCH_CONTRACT_VAR, default=None)
    Variable.set(BATCH_CONTRACT_VAR, json.dumps(contract))
    logger.info('%s: %s -> %s', BATCH_CONTRACT_VAR, previous, contract)
    return contract


@dag(
    dag_id='instacart_batch_load_v2',
    default_args=default_args,
    description='Incremental batch load from MinIO to raw schema (idempotent)',
    **COMMON_DAG_ARGS,
    tags=['dwh', 'instacart', 'raw'],
    params={'batch_num': Param(0, type='integer', minimum=0, maximum=NUM_BATCHES - 1)},
    doc_md=__doc__,
)
def instacart_batch_load_v2_dag():
    ref = load_reference_data()
    batch = load_batch(batch_num='{{ params.batch_num }}')
    quality = check_data_quality(batch_result=batch)
    contract = publish_batch_contract(quality_report=quality)
    # noinspection PyStatementEffect,PyTypeChecker
    ref >> batch >> quality >> contract  # type: ignore[arg-type]


instacart_batch_load_v2_dag_instance = instacart_batch_load_v2_dag()
