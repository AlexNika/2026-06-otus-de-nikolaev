# Тестовый контур проекта (TODO 5.1/5.2)

```text
tests/
├── ci/                  # requirements CI-job-ов (пины = airflow/Dockerfile)
│   ├── requirements-dbt.txt    # dbt-core/dbt-postgres (sql-lint, dbt-smoke)
│   ├── requirements-ruff.txt   # только ruff (лёгкий job python-lint)
│   ├── requirements-lint.txt   # sqlfluff + dbt-templater + ruff (sql-lint)
│   └── requirements-unit.txt   # airflow + провайдеры + pytest (unit-tests)
├── fixtures/
│   ├── seed_raw.sql            # мини-фикстура raw: батчи 0/1 (smoke_dbt.sh, CI)
│   ├── seed_scd2_update.sql    # «опоздавший» заказ батча 0 → SCD2 dim_users (CI)
│   └── seed_scd2_demo.sql      # демо SCD2 для защиты (scripts/demo_scd2.sh)
└── unit/                # pytest: _shared (utils/config/contract/audit/dbt/dq),
                         # data/utils + парсинг всех 5 DAG-ов (DagBag)
```

## CI (GitHub Actions, `.github/workflows/ci-project.yml`)

Триггер — только `project/**`. Jobs: `python-lint` (ruff по dags/plugins/data/
scripts/bi/tests/unit), `sql-lint` (sqlfluff, templater dbt, живой postgres:16;
**two-pass**: pass 1 на пустой БД линтит full-refresh-ветки моделей, затем
`dbt run` на мини-фикстуре создаёт отношения и pass 2 линтит инкрементальные
ветки — иначе `is_incremental()=false` молча пропускал бы SCD2-логику;
линтингуются также сингулярные тесты `dbt/instacart_dwh/tests`),
`compose-validate` (генерация тестового `.env` из `.env.example` — заполняются
только интерполируемые compose переменные — + `docker compose config` всех
профилей), `unit-tests` (pytest на ubuntu, Airflow ставится с официальными
constraints), `dbt-smoke` (postgres:16 + `scripts/ci_smoke_dbt.sh`: DDL →
батч 0 → freshness-гейт → full-refresh → батч 1 incremental → full-refresh
mart → 4 сегмента → SCD2-сценарий с проверкой версий `dds.dim_users`
и идемпотентности повторного прогона).

## Локальный запуск (Rigel, Windows)

- **ruff / sqlfluff** — из изолированного `.venv-ci` (Python 3.13, создаётся
  по аналогии с `.venv-profiling`):
  ```bash
  .venv-ci/Scripts/ruff.exe check airflow/dags airflow/plugins data scripts bi tests/unit
  ```
  sqlfluff с dbt-templater требует доступный PostgreSQL со схемами `init.sql`
  и host `dwh-postgres` из `dbt/profiles.yml` — на Windows-хосте имя не
  резолвится, поэтому запускать в контейнере в сети compose (см. ниже).
- **pytest** — Airflow 3 не импортируется на Windows (`os.register_at_fork` —
  POSIX-only), поэтому unit-тесты запускаются в Linux-контейнере из образа
  `airflow-dbt:v3.3.2` (Airflow и провайдеры уже внутри):
  ```bash
  MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd)":/work -w /work \
    --entrypoint bash airflow-dbt:v3.3.2 \
    -c "pip install -q pytest==9.2.0 && python -m pytest"
  ```
- **sqlfluff** (репетиция CI-job против smoke-БД; в CI two-pass — здесь БД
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
- **dbt-smoke** — `bash scripts/smoke_dbt.sh` (локальный стенд, шире CI:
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