"""
Профилирование данных Instacart DWH (ydata-profiling).
=================================================================

RUN (из project/, изолированное окружение .venv-profiling):
    .venv-profiling/Scripts/python.exe -m data.profile_data                     # все группы
    .venv-profiling/Scripts/python.exe -m data.profile_data --groups reference
    .venv-profiling/Scripts/python.exe -m data.profile_data --groups batch --batch-num 0
    .venv-profiling/Scripts/python.exe -m data.profile_data --groups marts --sample-rows 100000

ОКРУЖЕНИЕ (Python 3.10–3.13, pandas <3.0 – требования ydata-profiling 4.18.x;
основной project/.venv – Python 3.14 + pandas >=3.0.6, несовместим, поэтому
профилирование живёт в отдельном .venv-profiling):
    py -3.14 -m pip install --user uv
    uv venv --python 3.13 .venv-profiling
    uv pip install --python .venv-profiling/Scripts/python.exe -r data/requirements-profiling.txt

INPUT:  DWH PostgreSQL (raw.* / mart.*) – профилируется фактически загруженный
        слой, а не исходные CSV: отчёты воспроизводимы и на Rigel, и на MS-01
        (на MS-01 запускать с --host dwh-postgres --port 5432 внутри сети compose
        либо с хоста через проброшенный порт).
OUTPUT: docs/data_profiles/*.html + summary.json + README.md (сводка прогонов).
ENV:    project/.env – INSTACART_DATASOURCE_USERNAME/PASSWORD/DBNAME;
        INSTACART_DATASOURCE_HOST/PORT (дефолты localhost:5433 – хост-порт
        dwh-postgres из infrastructure/docker-compose-dwh-postgres.yaml).

Группы отчётов:
  reference – полные профили справочников raw.aisles/departments/products
              (minimal=False: корреляции и диаграммы пропусков включены);
  batch     – репрезентативный батч (дефолт batch_00): orders целиком,
              order_products – детерминированный сэмпл (minimal=True);
  marts     – ключевые витрины mart.fct_orders_enriched / mart.fct_user_segments
              (minimal=True, сэмплирование больших таблиц).

Сэмплирование: SELECT setseed(:seed) + ORDER BY random() LIMIT :n в одном
соединении – воспроизводимо при фиксированном --seed. Технические колонки
lineage (_batch_num, _file_name, _load_dt, src_batch_num) исключаются из
профилей; _source (prior/train) сохраняется как значимый признак происхождения.

AUTHOR: Alexander
PROJECT: OTUS DE-2026-06 Project work (Instacart DWH)
DATE: December 2026
"""

import argparse
import json
import logging
import os
from dataclasses import dataclass, replace
from datetime import datetime, UTC
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from ydata_profiling import ProfileReport

from data.utils import required, to_int

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# === PATHS ===
BASE_DIR = Path(__file__).resolve().parent       # project/data
PROJECT_DIR = BASE_DIR.parent                    # project

# project/.env – единственный .env стека (контракт .env проекта).
load_dotenv(PROJECT_DIR / '.env')

# Порог предупреждения о размере HTML (git не должен раздуваться).
MAX_HTML_MB = 5.0

# Технические колонки lineage, исключаемые из профилей (_source – значимый
# признак происхождения prior/train, сохраняется).
TECHNICAL_COLS = {'_batch_num', '_file_name', '_load_dt', 'src_batch_num'}


@dataclass(frozen=True)
class ProfileSpec:
    """Описание одного HTML-отчёта: источник, режим и имя файла."""
    group: str                  # reference | batch | marts
    table: str                  # schema.table в DWH
    report: str                 # имя файла без .html; {batch:02d} подставляется
    title: str                  # заголовок отчёта
    minimal: bool               # minimal=True – без корреляций/interactions
    sample: bool                # сэмплировать ORDER BY random() LIMIT n
    batch_filter: bool = False  # WHERE _batch_num = :batch_num


SPECS: list[ProfileSpec] = [
    ProfileSpec('reference', 'raw.aisles', 'aisles',
                'Справочник полок – raw.aisles', minimal=False, sample=False),
    ProfileSpec('reference', 'raw.departments', 'departments',
                'Справочник департаментов – raw.departments', minimal=False, sample=False),
    ProfileSpec('reference', 'raw.products', 'products',
                'Справочник товаров – raw.products', minimal=False, sample=False),
    ProfileSpec('batch', 'raw.orders', 'batch_{batch:02d}_orders',
                'Заказы батча {batch:02d} – raw.orders', minimal=True, sample=False,
                batch_filter=True),
    ProfileSpec('batch', 'raw.order_products', 'batch_{batch:02d}_order_products',
                'Позиции корзин батча {batch:02d} – raw.order_products (сэмпл)',
                minimal=True, sample=True, batch_filter=True),
    ProfileSpec('marts', 'mart.fct_orders_enriched', 'mart_fct_orders_enriched',
                'Витрина заказов – mart.fct_orders_enriched (сэмпл)',
                minimal=True, sample=True),
    ProfileSpec('marts', 'mart.fct_user_segments', 'mart_fct_user_segments',
                'Сегменты клиентов – mart.fct_user_segments (сэмпл)',
                minimal=True, sample=True),
]


def build_engine(args: argparse.Namespace):
    """SQLAlchemy engine к DWH по INSTACART_DATASOURCE_* (хост-порт 5433)."""
    host = args.host or os.getenv('INSTACART_DATASOURCE_HOST') or 'localhost'
    port = args.port or to_int(os.getenv('INSTACART_DATASOURCE_PORT'), default=5433)
    dbname = args.dbname or required('INSTACART_DATASOURCE_DBNAME')
    user = required('INSTACART_DATASOURCE_USERNAME')
    password = required('INSTACART_DATASOURCE_PASSWORD')
    url = (
        f'postgresql+psycopg://{quote_plus(user)}:{quote_plus(password)}'
        f'@{host}:{port}/{dbname}'
    )
    logger.info('DWH: %s@%s:%s/%s', user, host, port, dbname)
    return create_engine(url, pool_pre_ping=True), f'{dbname}@{host}:{port}'


def _fmt(n: int) -> str:
    """Число с пробелами-разделителями тысяч (русская локаль отчётов)."""
    return f'{n:,}'.replace(',', ' ')


def load_frame(engine, spec: ProfileSpec, args: argparse.Namespace) -> tuple[pd.DataFrame, int]:
    """Читает таблицу (целиком или детерминированным сэмплом) + общее число строк.

    setseed и ORDER BY random() выполняются в ОДНОМ соединении – сэмпл
    воспроизводим при фиксированном seed. random() parallel-unsafe, поэтому
    сэмпл снимается одним процессом без parallel-скана. Объём скана ограничен
    источником: батч-срез raw.order_products идёт по idx_raw_order_products_batch
    (~1.14M строк батча 0), mart.fct_orders_enriched – ~3.35M строк (~419 MB),
    а не все 33.8M позиций; поэтому сэмплирование укладывается в секунды.
    Технические колонки удаляются.
    """
    where = ' WHERE _batch_num = :batch_num' if spec.batch_filter else ''
    params: dict = {'batch_num': args.batch_num} if spec.batch_filter else {}

    with engine.connect() as conn:
        total_rows = conn.execute(
            text(f'SELECT count(*) FROM {spec.table}{where}'), params
        ).scalar_one()

        sql = f'SELECT * FROM {spec.table}{where}'
        if spec.sample:
            conn.execute(text('SELECT setseed(:seed)'), {'seed': args.seed})
            sql += ' ORDER BY random() LIMIT :limit'
            params = {**params, 'limit': args.sample_rows}
        df = pd.read_sql(text(sql), conn, params=params)

    df = df.drop(columns=[c for c in df.columns if c in TECHNICAL_COLS])
    logger.info(
        '%s: всего строк %s, в профиле %s%s',
        spec.table, _fmt(total_rows), _fmt(len(df)),
        ' (сэмпл)' if spec.sample and len(df) < total_rows else '',
    )
    return df, int(total_rows)


def report_kwargs(spec: ProfileSpec, description: str) -> dict:
    """Настройки ProfileReport: компактный HTML без потери диагностики."""
    kwargs: dict = {
        'title': spec.title,
        'progress_bar': False,
        'html': {'minify_html': True, 'full_width': True},
        'dataset': {'description': description},
    }
    if spec.minimal:
        kwargs['minimal'] = True
    else:
        # Полный профиль справочников: без тяжёлых interactions/matrix/heatmap
        # (размер HTML и время генерации), корреляции pearson + phi_k достаточно.
        kwargs.update({
            'interactions': {'continuous': False},
            'missing_diagrams': {'matrix': False, 'heatmap': False},
            'correlations': {
                'pearson': {'calculate': True},
                'spearman': {'calculate': False},
                'kendall': {'calculate': False},
                'phi_k': {'calculate': True},
                'cramers': {'calculate': False},
            },
        })
    return kwargs


def render_readme(out_dir: Path, summary: dict) -> None:
    """README.md из summary.json (переживает частичные прогоны --groups)."""
    lines = [
        '# Профили данных (ydata-profiling)',
        '',
        'HTML-отчёты профилирования слоёв DWH – эталонные карточки данных: [../data_cards.md](../data_cards.md).',
        'Генерируются скриптом `data/profile_data.py` (окружение `.venv-profiling`, Python 3.10–3.13).',
        '',
        'Перегенерация (из `project/`, стек поднят, данные загружены):',
        '',
        '```bash',
        '.venv-profiling/Scripts/python.exe -m data.profile_data            # все 7 отчётов (Windows/Rigel)',
        '.venv-profiling/Scripts/python.exe -m data.profile_data --groups reference',
        '.venv-profiling/bin/python -m data.profile_data  # Linux/MS-01 (venv – тем же requirements-profiling.txt)',
        '```',
        '',
        '| Отчёт | Источник | Режим | Всего строк | В профиле | Размер | Сгенерирован (UTC) |',
        '|---|---|---|---|---|---|---|',
    ]
    for name in sorted(summary):
        m = summary[name]
        mode = 'minimal' if m['minimal'] else 'full'
        if m['sampled']:
            mode += f", сэмпл {_fmt(m['profiled_rows'])} (seed={m['seed']})"
        size_mb = float(m['size_bytes']) / 1024 / 1024
        lines.append(
            f"| [{name}.html]({name}.html) | `{m['source']}` | {mode} "
            f"| {_fmt(m['total_rows'])} | {_fmt(m['profiled_rows'])} "
            f"| {size_mb:.2f} MB | {m['generated_at']} |"
        )
    lines += [
        '',
        'Технические колонки lineage (`_batch_num`, `_file_name`, `_load_dt`, `src_batch_num`)',
        'исключены из профилей; `_source` (prior/train) сохранён.',
        '',
    ]
    (out_dir / 'README.md').write_text('\n'.join(lines), encoding='utf-8', newline='\n')


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Профилирование DWH (ydata-profiling): HTML-отчёты в docs/data_profiles/.',
    )
    parser.add_argument('--groups', default='all',
                        help='Группы отчётов через запятую: reference,batch,marts или all (дефолт all).')
    parser.add_argument('--batch-num', type=int, default=0,
                        help='Номер батча для группы batch (дефолт 0).')
    parser.add_argument('--sample-rows', type=int, default=200_000,
                        help='Размер сэмпла для больших таблиц (дефолт 200000).')
    parser.add_argument('--seed', type=float, default=0.42,
                        help='setseed для воспроизводимого сэмпла (дефолт 0.42).')
    parser.add_argument('--output-dir', default=str(PROJECT_DIR / 'docs' / 'data_profiles'),
                        help='Каталог HTML-отчётов (дефолт docs/data_profiles).')
    parser.add_argument('--host', default=None, help='Хост DWH (дефолт INSTACART_DATASOURCE_HOST или localhost).')
    parser.add_argument('--port', type=int, default=None, help='Порт DWH (дефолт INSTACART_DATASOURCE_PORT или 5433).')
    parser.add_argument('--dbname', default=None, help='БД DWH (дефолт INSTACART_DATASOURCE_DBNAME).')
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    groups = {g.strip() for g in args.groups.split(',')}
    if 'all' in groups:
        groups = {s.group for s in SPECS}
    unknown = groups - {s.group for s in SPECS}
    if unknown:
        raise SystemExit(f'Неизвестные группы: {sorted(unknown)}; допустимы reference,batch,marts,all')
    if not 0 <= args.batch_num <= 29:
        raise SystemExit(f'--batch-num вне диапазона 0..29: {args.batch_num}')
    if args.sample_rows < 1:
        raise SystemExit('--sample-rows должен быть >= 1')
    if not -1.0 <= args.seed <= 1.0:
        raise SystemExit(f'--seed вне диапазона setseed [-1, 1]: {args.seed}')

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = out_dir / 'summary.json'
    summary: dict = json.loads(summary_path.read_text(encoding='utf-8')) if summary_path.is_file() else {}

    engine, db_label = build_engine(args)
    generated = 0
    for spec in SPECS:
        if spec.group not in groups:
            continue
        report_name = spec.report.format(batch=args.batch_num)
        title = spec.title.format(batch=args.batch_num)
        df, total_rows = load_frame(engine, spec, args)
        if df.empty:
            raise SystemExit(f'{spec.table}: 0 строк – загрузите батчи (instacart_batch_load_v2) перед профилированием')

        sampled = spec.sample and len(df) < total_rows
        description = (
            f'Источник: {spec.table} (БД {db_label}). '
            f'Всего строк: {_fmt(total_rows)}; в профиле: {_fmt(len(df))}'
        )
        if sampled:
            description += f' – детерминированный сэмпл (setseed={args.seed}, LIMIT {args.sample_rows})'
        description += '. Технические колонки lineage исключены.'

        logger.info('Генерация профиля %s (%s)...', report_name, 'minimal' if spec.minimal else 'full')
        report = ProfileReport(df, **report_kwargs(replace(spec, report=report_name, title=title), description))
        out_path = out_dir / f'{report_name}.html'
        report.to_file(out_path)
        # Публичная типографика: единственное длинное тире в отчёте – внутри
        # неиспользуемого CSS-правила Bootstrap (.blockquote-footer::before);
        # нормализуем в среднее, чтобы в публичном артефакте не было U+2014.
        # noinspection PyTypeChecker
        out_path.write_bytes(
            out_path.read_bytes().replace(b'content:"\xe2\x80\x94', b'content:"\xe2\x80\x93')
        )

        size = out_path.stat().st_size
        if size > MAX_HTML_MB * 1024 * 1024:
            logger.warning(
                '%s: %.2f MB > %.1f MB – отчёт раздувает git, пересмотрите настройки профиля',
                out_path.name, size / 1024 / 1024, MAX_HTML_MB,
            )
        summary[report_name] = {
            'source': spec.table,
            'group': spec.group,
            'minimal': spec.minimal,
            'sampled': sampled,
            'batch_num': args.batch_num if spec.batch_filter else None,
            'sample_rows': args.sample_rows if sampled else None,
            'seed': args.seed if sampled else None,
            'total_rows': total_rows,
            'profiled_rows': len(df),
            'size_bytes': size,
            'db': db_label,
            'generated_at': datetime.now(UTC).strftime('%Y-%m-%d %H:%M'),
        }
        generated += 1
        logger.info('%s: %.2f MB', out_path.name, size / 1024 / 1024)

    engine.dispose()
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n',
                            encoding='utf-8', newline='\n')
    render_readme(out_dir, summary)
    logger.info('Готово: %s отчёт(ов) в %s (+ summary.json, README.md)', generated, out_dir)


if __name__ == '__main__':
    main()
