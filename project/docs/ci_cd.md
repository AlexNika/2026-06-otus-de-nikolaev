# CI/CD проекта Instacart DWH

Документ описывает контур CI/CD проекта: проверки на Pull Request,
интеграционный smoke DWH+dbt, сборку Docker-образа Airflow, публикацию
документации на GitHub Pages и защиту ветки `master`.

Все workflow лежат в корне git-репозитория `.github/workflows/` и триггерятся
только изменениями `project/**` (плюс сам файл workflow) – домашние работы
`hw01..hw08` проверки не запускают.

## 1. CI – `.github/workflows/ci-project.yml`

Триггеры: `pull_request` (любой ветки), `push` в `master`, `workflow_dispatch`.
Concurrency: `ci-project-<ref>`, устаревшие прогоны отменяются.

| Job | Что проверяет | Ключевые детали |
|---|---|---|
| `python-lint` | `ruff` по `airflow/dags`, `airflow/plugins`, `data`, `scripts`, `bi`, `tests/unit` | конфиг `project/pyproject.toml` (E/F/W/B/UP, line-length 120, py313) |
| `sql-lint` | `sqlfluff` (templater dbt) моделей и сингулярных тестов | живой `postgres:16` + `init.sql` + мини-фикстура; **two-pass**: full-refresh-ветки на пустой БД, затем `dbt run` создаёт отношения и линтуются инкрементальные ветки (SCD2) |
| `compose-validate` | `docker compose config --quiet` всех профилей | тестовый `.env` генерируется `scripts/ci_env_from_example.py` из `.env.example` (только `${VAR:?}` и численные интерполяции) |
| `unit-tests` | `pytest` (`tests/unit`, 134 теста) | Airflow 3.3.2 + провайдеры с официальными constraints-3.13; `_shared`, `data/utils`, DagBag всех 5 DAG-ов |
| `dbt-smoke` | интеграционный smoke DWH+dbt | `services: postgres:16` + `scripts/ci_smoke_dbt.sh`: DDL → freshness-гейт → full-refresh батча 0 → incremental батча 1 → full-refresh mart → 4 сегмента → SCD2 (закрытие v1, текущая v2, идемпотентность) |
| `docker-build` | сборка образа `airflow-dbt` | `docker/build-push-action` + buildx, **без push** в реестр, кэш `type=gha,scope=airflow-dbt,mode=max`; `load: true` + финальная проверка `dbt --version`, `airflow version` и импорта провайдеров (postgres/amazon/standard) внутри собранного образа |

Версии инструментов пинуются в `project/tests/ci/requirements-*.txt`
(dbt – идентично `airflow/Dockerfile`). Локальные репетиции job-ов –
[tests/README.md](../tests/README.md).

## 2. CD – `.github/workflows/docs-pages.yml`

Публикация документации на **GitHub Pages**:
<https://alexnika.github.io/2026-06-otus-de-nikolaev/> *(ссылка актуальна после
первого деплоя из master)*.

- **Триггеры**: `push` в `master` (merge PR) и `workflow_dispatch` – деплой;
  `pull_request` – только сборка сайта (job `build`, required check
  `Docs site build`), без деплоя.
- **Сборка** (`scripts/ci_docs_site.sh`, самодостаточный):
  1. `services: postgres:16` + `scripts/init.sql` + мини-фикстура батча 0;
  2. `dbt run --full-refresh` со smoke-порогами (`cooccurrence_min_support=2`,
     пороги сегментации – как в `ci_smoke_dbt.sh`): отношения не пустые,
     каталог и lineage репрезентативны;
  3. `dbt docs generate` → `index.html` + `catalog.json` + `manifest.json`;
  4. сборка `_site/`: `dbt/` (docs), `data_profiles/` (HTML-отчёты
     ydata-profiling на **полных данных** – берутся из git,
     `docs/data_profiles/`), `data_cards.html` (рендер `docs/data_cards.md`
     через `markdown`), landing `index.html` (`docs/pages/index.html`),
     `.nojekyll` (страховка от Jekyll-обработки).
- **Деплой**: `actions/upload-pages-artifact` + `actions/deploy-pages`,
  environment `github-pages`. Permissions по наименьшим привилегиям:
  `contents: read` на уровне workflow, `pages: write` / `id-token: write` –
  только job `deploy`. Артефакт на PR загружается намеренно (превью сайта
  для ревью, retention 1 день), деплой на PR не выполняется.
  Concurrency `pages-<ref>`, `cancel-in-progress: false` (деплой не прерывается).

**Ограничение каталога**: `dbt docs generate` выполняется против мини-фикстуры
CI, поэтому структура моделей, типы колонок, описания и lineage-граф
актуальны. Каталог dbt-postgres не содержит row count/размеров (только
структура, типы и комментарии), поэтому цифры полных данных на сайте
не публикуются. Профили ydata-profiling, напротив, сняты с полных
данных (Rigel/Algol) и закоммичены в `docs/data_profiles/`.

**Публичная чистота Pages**: на страницах сайта используется среднее тире
(U+2013) вместо длинного (U+2014); ссылки и упоминания приватных рабочих файлов
репозитория не публикуются. Относительные `.md`-ссылки карточек данных
переписываются при рендере в GitHub blob (с сохранением якорей), `.html`-профили
остаются относительными.

Первичное включение Pages (однократно, права admin):

```bash
gh api --method POST repos/AlexNika/2026-06-otus-de-nikolaev/pages \
  -f build_type=workflow
```

## 3. Защита ветки `master`

Настройка идемпотентным скриптом `scripts/setup_branch_protection.sh`
(требует `gh` с правами admin):

```bash
bash scripts/setup_branch_protection.sh            # AlexNika/2026-06-otus-de-nikolaev, master
bash scripts/setup_branch_protection.sh OWNER/REPO BRANCH
```

Правила (соответствуют принятому Git Workflow проекта: только PR в `master`):

- **Запрет прямого push в `master`** – только через Pull Request
  (`required_pull_request_reviews`, `required_approving_review_count: 0` –
  соло-репозиторий, владелец не может approve собственный PR).
- **Обязательные CI status checks (7)**: `Python lint (ruff)`,
  `SQL lint (sqlfluff)`, `Docker Compose validation`, `Unit tests (pytest)`,
  `DWH + dbt smoke (PostgreSQL 16)`, `Airflow image build`, `Docs site build`.
  Все checks с `app_id: 15368` (GitHub Actions) – гейт засчитывает только
  checks этого приложения. `strict: false` – не требовать up-to-date ветку
  (лишний friction при последовательных PR в соло-репозитории).
- **`enforce_admins: false` (admin bypass)** – осознанное решение владельца:
  CI триггерится только `project/**`, поэтому PR, меняющие исключительно
  `hw01..hw08`, не получают required checks и без bypass заблокировались бы
  навсегда. Владелец мержит такие PR через «Merge without waiting for
  requirements»; проектные PR гейтятся CI полностью.
- Запрет force-push и удаления ветки; `required_conversation_resolution: true`
  (все review-комментарии должны быть resolved); линейная история не требуется
  (PR мержатся merge-коммитами).

Проверка текущих правил:

```bash
gh api repos/AlexNika/2026-06-otus-de-nikolaev/branches/master/protection
```

## 4. Доставка на Algol

CI/CD не деплоит на Algol автоматически: после merge PR владелец выполняет
`git pull --ff-only` в `/opt/instacart-dwh` и, если менялись
DDL/.env/compose/образ, применяет соответствующий чеклист
(`infrastructure/monitoring/README.md`, `docs/datalens.md` §7).
