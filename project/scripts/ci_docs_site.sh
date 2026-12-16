#!/usr/bin/env bash
# Сборка статического сайта документации для GitHub Pages.
# Самодостаточный скрипт (по аналогии с scripts/ci_smoke_dbt.sh): работает
# напрямую с PostgreSQL по env PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE
# (в CI – services: postgres:16) и dbt из PATH (tests/ci/requirements-docs.txt).
#
# ВАЖНО: dbt/profiles.yml использует host dwh-postgres – в CI job добавляется
# alias `127.0.0.1 dwh-postgres` в /etc/hosts (порт 5432 проброшен сервиса).
#
# Шаги: DDL + мини-фикстура батча 0 -> dbt run --full-refresh (каталогу нужны
# реальные отношения) -> dbt docs generate -> сборка _site:
#   dbt/           – index.html + catalog.json + manifest.json (lineage-граф);
#   data_profiles/ – HTML-отчёты ydata-profiling на ПОЛНЫХ данных (из git);
#   data_cards.html – рендер docs/data_cards.md (markdown + tables);
#   index.html     – landing-страница docs/pages/index.html.
# Каталог dbt docs собирается на мини-фикстуре CI; каталог dbt-postgres
# содержит структуру/типы/комментарии (без row count), цифры полных данных
# на сайте не публикуются (зафиксировано в docs/ci_cd.md).
#
# Использование: bash scripts/ci_docs_site.sh [SITE_DIR]  (default: _site)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${PGHOST:=localhost}" "${PGPORT:=5432}" "${PGUSER:=instacart}" "${PGDATABASE:=instacart}"
export PGHOST PGPORT PGUSER PGDATABASE
PSQL="psql -X -v ON_ERROR_STOP=1 -v VERBOSITY=terse -q"
# CI_DBT_PROFILES_DIR – override для локальной отладки против проброшенного порта
# (в CI используется штатный dbt/profiles.yml + hosts-alias).
DBT_DIRS="--project-dir dbt/instacart_dwh --profiles-dir ${CI_DBT_PROFILES_DIR:-dbt}"
SITE_DIR="${1:-_site}"
# Пороги smoke-контура (как в ci_smoke_dbt.sh): на мини-фикстуре cooccurrence
# не пустой (min_support=2), пороги сегментации понижены – каталог и lineage
# репрезентативны (ненулевые MV вместо пустых отношений).
SMOKE_VARS='"order_anchor_date": "2026-01-15", "cooccurrence_min_support": 2, "segment_champions_min_orders": 4, "segment_champions_min_reorder_rate": 0.5, "segment_loyal_min_orders": 3, "segment_loyal_min_reorder_rate": 0.4, "segment_regular_min_orders": 2'

# 1. Пакеты dbt (dbt_utils) – самодостаточность в чистом CI-окружении.
dbt deps $DBT_DIRS

# 2. DDL и батч 0 (фикстура идемпотентна).
$PSQL -d "$PGDATABASE" -f scripts/init.sql
$PSQL -d "$PGDATABASE" -v load_batch1=false -f tests/fixtures/seed_raw.sql

# 3. Отношения всех слоёв (без тестов – каталогу нужны только таблицы/views/MV).
dbt run $DBT_DIRS --full-refresh --vars "{\"batch_num\": 0, $SMOKE_VARS}"

# 4. Каталог + manifest + index.html (интерактивный lineage-граф).
dbt docs generate $DBT_DIRS --vars "{\"batch_num\": 0, $SMOKE_VARS}"

# 5. Сборка сайта.
rm -rf "$SITE_DIR"
mkdir -p "$SITE_DIR/dbt" "$SITE_DIR/data_profiles"
cp dbt/instacart_dwh/target/index.html "$SITE_DIR/dbt/"
cp dbt/instacart_dwh/target/catalog.json "$SITE_DIR/dbt/"
cp dbt/instacart_dwh/target/manifest.json "$SITE_DIR/dbt/"
cp docs/data_profiles/*.html "$SITE_DIR/data_profiles/"
cp docs/data_profiles/summary.json "$SITE_DIR/data_profiles/"
cp docs/pages/index.html "$SITE_DIR/index.html"
# Страховка от Jekyll-обработки (пути/файлы с ведущим _); при build_type=workflow
# не требуется, но стандартна для статических сайтов Pages.
touch "$SITE_DIR/.nojekyll"

# 6. Карточки данных: markdown -> HTML (таблицы + fenced code).
# Относительные ссылки на .md (architecture.md, scd2_demo.md,
# data_profiles/README.md) переписываются в GitHub blob: этих файлов на
# сайте нет; ссылки на data_profiles/*.html остаются относительными.
python - "$SITE_DIR" <<'PY'
import pathlib
import posixpath
import re
import sys

import markdown

site = pathlib.Path(sys.argv[1])
# Вендорный marked.js внутри dbt docs при рендере описаний (smartypants)
# заменяет «---» на длинное тире; нормализуем строку замены в среднее,
# чтобы публичный рендер соответствовал типографике сайта.
dbt_index = site / "dbt" / "index.html"
dbt_index.write_bytes(
    dbt_index.read_bytes().replace(b'.replace(/---/g,"\xe2\x80\x94")', b'.replace(/---/g,"\xe2\x80\x93")')
)
body = markdown.markdown(
    pathlib.Path("docs/data_cards.md").read_text(encoding="utf-8"),
    extensions=["tables", "fenced_code"],
)
GITHUB_BLOB = "https://github.com/AlexNika/2026-06-otus-de-nikolaev/blob/master/"


def _md_to_github(m):
    href = m.group(1)
    path, sep, frag = href.partition("#")
    if href.startswith(("http://", "https://", "#", "mailto:")) or not path.endswith(".md"):
        return m.group(0)
    # data_cards.md лежит в docs/: относительные пути (в т.ч. ../) резолвим
    # от project/docs и нормализуем от корня репозитория; якорь сохраняем.
    resolved = posixpath.normpath(posixpath.join("project/docs", path))
    return f'href="{GITHUB_BLOB}{resolved}{sep}{frag}"'


body = re.sub(r'href="([^"]+)"', _md_to_github, body)
# Публичная типографика Pages: длинное тире заменяется на среднее
# (страховка на будущие правки data_cards.md).
body = body.replace("—", "–")
head = """<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Карточки данных – Instacart DWH</title>
<style>
body { font-family: -apple-system, "Segoe UI", Roboto, sans-serif; max-width: 960px;
       margin: 2rem auto; padding: 0 1rem; line-height: 1.55; color: #1f2328; }
table { border-collapse: collapse; margin: 1rem 0; }
th, td { border: 1px solid #d0d7de; padding: 6px 12px; text-align: left; }
th { background: #f6f8fa; }
code { background: #f6f8fa; padding: 2px 5px; border-radius: 4px; }
pre code { display: block; padding: 12px; overflow-x: auto; }
a { color: #0969da; }
</style>
</head>
<body>
<p><a href="index.html">&larr; На главную</a></p>
"""
(site / "data_cards.html").write_text(head + body + "\n</body>\n</html>\n", encoding="utf-8")
PY

echo "DOCS SITE OK: $SITE_DIR (dbt docs + data_profiles + data_cards + landing)"
