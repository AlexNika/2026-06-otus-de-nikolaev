# Тестовый контур проекта

```text
tests/
├── ci/                  # requirements CI-job-ов (пины = airflow/Dockerfile)
│   ├── requirements-dbt.txt    # dbt-core/dbt-postgres (sql-lint, dbt-smoke)
│   ├── requirements-ruff.txt   # только ruff (лёгкий job python-lint)
│   ├── requirements-lint.txt   # sqlfluff + dbt-templater + ruff (sql-lint)
│   ├── requirements-unit.txt   # airflow + провайдеры + pytest (unit-tests)
│   └── requirements-docs.txt   # dbt + markdown (docs-pages)
├── fixtures/
│   ├── seed_raw.sql            # мини-фикстура raw: батчи 0/1 (smoke_dbt.sh, CI)
│   ├── seed_scd2_update.sql    # «опоздавший» заказ батча 0 → SCD2 dim_users (CI)
│   └── seed_scd2_demo.sql      # демо SCD2 для защиты (scripts/demo_scd2.sh)
└── unit/                # pytest: _shared (utils/config/contract/audit/dbt/dq),
                         # data/utils + парсинг всех 5 DAG-ов (DagBag)
```

## CI (GitHub Actions, `.github/workflows/ci-project.yml`)

Триггер – только `project/**`. Jobs: `python-lint` (ruff по dags/plugins/data/
scripts/bi/tests/unit), `sql-lint` (sqlfluff, templater dbt, живой postgres:16;
**two-pass**: pass 1 на пустой БД линтит full-refresh-ветки моделей, затем
`dbt run` на мини-фикстуре создаёт отношения и pass 2 линтит инкрементальные
ветки – иначе `is_incremental()=false` молча пропускал бы SCD2-логику;
линтингуются также сингулярные тесты `dbt/instacart_dwh/tests`),
`compose-validate` (генерация тестового `.env` из `.env.example` – заполняются
только интерполируемые compose переменные – + `docker compose config` всех
профилей), `unit-tests` (pytest на ubuntu, Airflow ставится с официальными
constraints), `dbt-smoke` (postgres:16 + `scripts/ci_smoke_dbt.sh`: DDL →
батч 0 → freshness-гейт → full-refresh → батч 1 incremental → full-refresh
mart → 4 сегмента → SCD2-сценарий с проверкой версий `dds.dim_users`
и идемпотентности повторного прогона), `docker-build` (сборка образа
`airflow-dbt` из `airflow/Dockerfile` без push, кэш GHA + проверка
`dbt --version` / `airflow version` внутри образа).

CD: `.github/workflows/docs-pages.yml` – сборка сайта документации
(`scripts/ci_docs_site.sh`: dbt docs generate на мини-фикстуре + HTML-профили
ydata-profiling + карточки данных) и публикация на GitHub Pages при merge
в `master`. Подробно – [docs/ci_cd.md](../docs/ci_cd.md).

## Локальный запуск (Rigel, Windows)

- **ruff / sqlfluff** – из изолированного `.venv-ci` (Python 3.13, создаётся
  по аналогии с `.venv-profiling`):
  ```bash
  .venv-ci/Scripts/ruff.exe check airflow/dags airflow/plugins data scripts bi tests/unit
  ```
  sqlfluff с dbt-templater требует доступный PostgreSQL со схемами `init.sql`
  и host `dwh-postgres` из `dbt/profiles.yml` – на Windows-хосте имя не
  резолвится, поэтому запускать в контейнере в сети compose (см. ниже).
- **pytest** – Airflow 3 не импортируется на Windows (`os.register_at_fork` –
  POSIX-only), поэтому unit-тесты запускаются в Linux-контейнере из образа
  `airflow-dbt:v3.3.2` (Airflow и провайдеры уже внутри):
  ```bash
  MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd)":/work -w /work \
    --entrypoint bash airflow-dbt:v3.3.2 \
    -c "pip install -q pytest==9.2.0 && python -m pytest"
  ```
- **sqlfluff** (репетиция CI-job против smoke-БД; в CI two-pass – здесь БД
  уже с отношениями, линтуются инкрементальные ветки):
  ```bash
  MSYS_NO_PATHCONV=1 docker run --rm --network instacart-dwh-network \
    -v "$(pwd)":/work -w /work \
    -e INSTACART_DATASOURCE_DBNAME=instacart_smoke \
    -e INSTACART_DATASOURCE_USERNAME=instacart \
    -e INSTACART_DATASOURCE_PASSWORD=<из .env> \
    --entrypoint bash airflow-dbt:v3.3.2 \
    -c "pip install -q sqlfluff==4.6.0 sqlfluff-templater-dbt==4.6.0 && sqlfluff lint dbt/instacart_dwh/models dbt/instacart_dwh/tests"
  ```
- **dbt-smoke** – `bash scripts/smoke_dbt.sh` (локальный стенд, шире CI:
  плюс персистенция DQ и негативные тесты) либо репетиция CI-скрипта
  `scripts/ci_smoke_dbt.sh` в контейнере против отдельной БД:
  ```bash
  # создать репетиционную БД (одноразово; после merge можно дропнуть)
  docker compose -f infrastructure/docker-compose.yaml exec -T dwh-postgres \
    psql -U instacart -d postgres -c "CREATE DATABASE instacart_ci_smoke OWNER instacart"
  # контейнер в сети compose: PGHOST=dwh-postgres, PGDATABASE=instacart_ci_smoke,
  # INSTACART_DATASOURCE_DBNAME=instacart_ci_smoke (+ пароль из .env),
  # образ airflow-dbt:v3.3.2, postgresql-client доставляется apt-get (под root),
  # скрипт запускается от airflow: su airflow -c 'bash scripts/ci_smoke_dbt.sh'
  ```
- **docker-build** – локальная сборка образа и проверка инструментов
  (в CI то же самое через buildx + GHA cache, без push):
  ```bash
  docker build -f airflow/Dockerfile -t airflow-dbt:ci-rehearsal airflow
  # ENTRYPOINT базового образа – «/entrypoint airflow»: явный --entrypoint обязателен
  docker run --rm --entrypoint dbt airflow-dbt:ci-rehearsal --version
  docker run --rm --entrypoint airflow airflow-dbt:ci-rehearsal version
  docker run --rm --entrypoint python airflow-dbt:ci-rehearsal -c "import airflow.providers.postgres, airflow.providers.amazon, airflow.providers.standard"
  ```
- **docs-pages** – репетиция сборки сайта против отдельной БД
  `instacart_ci_docs` (создать по аналогии с `instacart_ci_smoke`):
  ```bash
  # контейнер в сети compose (PGHOST=dwh-postgres, PGDATABASE=instacart_ci_docs,
  # INSTACART_DATASOURCE_DBNAME=instacart_ci_docs, PGPASSWORD и пароль из .env);
  # apt – под root (-u root), pip и скрипт – под airflow (pip-обёртка образа
  # запрещает root; ENTRYPOINT образа – «/entrypoint airflow», нужен bash):
  MSYS_NO_PATHCONV=1 docker run --rm -u root --network instacart-dwh-network \
    -v "$(pwd)":/work -w /work \
    -e PGHOST=dwh-postgres -e PGDATABASE=instacart_ci_docs \
    -e PGPASSWORD=<из .env> \
    -e INSTACART_DATASOURCE_DBNAME=instacart_ci_docs \
    -e INSTACART_DATASOURCE_USERNAME=instacart \
    -e INSTACART_DATASOURCE_PASSWORD=<из .env> \
    --entrypoint bash airflow-dbt:v3.3.2 \
    -c "apt-get update -qq && apt-get install -y -qq postgresql-client >/dev/null \
        && su airflow -c 'pip install -q markdown==3.11.4 && bash scripts/ci_docs_site.sh' \
        && ls -la _site _site/dbt _site/data_profiles"
  # результат: _site/ (gitignored) – открыть _site/index.html в браузере;
  # репетиционную БД после проверки можно дропнуть
  ```
