# Instacart DWH – Хранилище данных и аналитические витрины для сети супермаркетов

[![CI project](https://github.com/AlexNika/2026-06-otus-de-nikolaev/actions/workflows/ci-project.yml/badge.svg?branch=master)](https://github.com/AlexNika/2026-06-otus-de-nikolaev/actions/workflows/ci-project.yml)
[![Docs (GitHub Pages)](https://github.com/AlexNika/2026-06-otus-de-nikolaev/actions/workflows/docs-pages.yml/badge.svg?branch=master)](https://alexnika.github.io/2026-06-otus-de-nikolaev/)

Выпускной проект курса **OTUS Data Engineer**: воспроизводимое DWH-решение полного цикла на данных *Instacart Market Basket Analysis* – от потоковой подготовки батчей и объектного хранилища до послойных трансформаций с SCD Type 2, контура Data Quality, BI-дашбордов, мониторинга и CI/CD.

> **Онлайн-документация (GitHub Pages)**: [dbt docs (каталог моделей и lineage-граф), HTML-профили `ydata-profiling` и эталонные карточки данных](https://alexnika.github.io/2026-06-otus-de-nikolaev/).

---

## Цель проекта и бизнес-задача

Сеть супермаркетов / сервис доставки продуктов накапливает миллионы заказов и десятки миллионов позиций корзин. Сырые транзакционные выгрузки непригодны для оперативной аналитики: тяжёлые запросы выполняются непредсказуемо, нет единых определений метрик (Reorder Rate, размер корзины, когорты, кросс-продажи), не контролируется качество входящих данных и отсутствуют сигналы о деградации пайплайнов.

**Решение** реализует сквозной аналитический конвейер (`Ingestion → DWH → Marts → DQ → Observability → BI`) с единым словарём натуральных метрик и отвечает на бизнес-вопросы четырёх групп стейкхолдеров:

| Стейкхолдер | Ключевые вопросы | Витрины (`mart.*`) | Вкладка DataLens |
|---|---|---|---|
| **Операционный директор / логистика** | Пики нагрузки по дням недели и часам, динамика заказов, размер корзины в будни/выходные | `fct_hourly_order_patterns`, `fct_daily_orders_kpi`, `fct_orders_enriched` | 1 – Executive Overview |
| **Категорийный менеджер** | Объёмы и Reorder Rate по департаментам и полкам, топ товаров, якорные товары (`add_to_cart_order = 1`) | `fct_department_summary`, `fct_aisle_summary`, `fct_product_popularity`, `fct_reorder_summary`, `fct_cart_position_analysis` | 2 – Ассортимент и категории |
| **Маркетолог / CRM** | Поведенческая сегментация клиентов (RFM без стоимости), купол корзины по номеру заказа, когортное удержание | `dim_users`, `fct_user_segments`, `fct_user_order_history`, `fct_user_retention` | 3 – Клиенты и удержание |
| **Продуктовый аналитик / мерчендайзинг** | Пары товаров, покупаемые вместе (`support`, `confidence`, `lift`) для кросс-продаж | `fct_product_cooccurrence` | 4 – Market Basket Analysis |

Подробное описание бизнес-контекста, словаря метрик, FR/NFR и допущений источника – в [docs/business_requirements.md](docs/business_requirements.md).

---

## Ключевые цифры финального полного прогона

Полный датасет **30 батчей** (`batch_00..batch_29`, `user_id % 30`) прогнан сквозным оркестратором `scripts/run_full_pipeline.sh` с финальной пересборкой всех витрин (`full_refresh=true`):

| Показатель | Фактическое значение |
|---|---|
| Объём данных | **3 346 083** заказа · **33 819 106** позиций корзин · **206 209** пользователей · **49 688** товаров · 134 полки · 21 департамент |
| Размер БД PostgreSQL | **16 GB** (`raw` 5.6 GB · `dds` 5.0 GB · `mart` 5.0 GB · `control` 2.9 MB) |
| Сквозное время 30 батчей + `full_refresh` marts | **2 ч 07 м 28 с** (**31/31** DagRun `SUCCESS`) |
| Загрузка одного батча в `raw.*` | **6.84 с** в среднем (`DELETE` + `COPY` + `raw.load_log` в одной транзакции) |
| Финальный `full_refresh` всех 18 витрин | **100.47 с** (`fct_product_cooccurrence` на 600 388 парах – **77.20 с**) + 165 mart-тестов за **26.88 с** |
| Data Quality (`control.dq_test_results`) | **7 035** проверок за прогон (**100% pass**, 0 fail/warn/error) |
| Ключевые бизнес-метрики | Средний размер корзины **10.11** позиции · глобальный Reorder Rate **59.01%** · сегменты: Champions 11.5%, Loyal 31.7%, Regular 52.6%, Occasional / At Risk 4.2% |

---

## Технологический стек

| Слой | Технологии |
|---|---|
| **Подготовка источника** | Python 3, `pandas` (streaming chunking), `boto3` (`data/data_preparation.py`) |
| **Объектное хранилище (Landing)** | MinIO (`pgsty/minio:latest`, S3-совместимое хранилище, bucket `instacart-bucket`) |
| **Хранилище данных (DWH)** | PostgreSQL 16.11 (`dwh-postgres`), слои `raw` / `staging` / `dds` / `mart` / `control` |
| **Трансформации и DQ** | dbt-core 1.12.5, dbt-postgres 1.11.0, `dbt_utils` 1.4.1 (28 моделей, ~282 теста, `dbt source freshness`, SCD Type 2) |
| **Профилирование** | `ydata-profiling` (`data/profile_data.py` → 7 HTML-отчётов + [эталонные карточки данных](docs/data_cards.md)) |
| **Оркестрация** | Apache Airflow 3.3.2 (`CeleryExecutor`, Redis 7.2, кастомный образ `airflow-dbt:v3.3.2`, 5 `*_v2` DAG-ов) |
| **BI и визуализация** | DataLens open-source v2.9.0 (9 однокорневых датасетов, дашборд 4 вкладки / 21 чарт, read-only роль `datalens_ro`) |
| **Мониторинг и алертинг** | Prometheus v3.5.0, Grafana 12.1.0 (3 дашборда), Alertmanager v0.28.1 (8 правил алертинга), `postgres-exporter`, `statsd-exporter`, MinIO `/metrics` |
| **CI/CD** | GitHub Actions (7 обязательных проверок на PR: `ruff`, `sqlfluff` two-pass, `docker compose config`, `pytest` 134 теста, интеграционный `dbt-smoke` на PostgreSQL 16, сборка образа Airflow, сборка docs) + GitHub Pages |

---

## Архитектура решения

### Общая архитектура (High-Level)

![Общая архитектура решения](docs/diagrams/01_high_level_architecture.png)

### Модель данных и слои DWH

![Модель данных DWH](docs/diagrams/02_dwh_data_model.png)

- **`raw`** – сырые таблицы (`orders`, `order_products`, `products`, `aisles`, `departments`) с lineage-колонками (`_batch_num`, `_file_name`, `_load_dt`, `_source`) и журнал загрузок `raw.load_log`.
- **`staging`** – 5 view поверх `raw`: типизация, очистка, синтез `order_date` от якоря `order_anchor_date`.
- **`dds`** – Star Schema (`fct_orders`, `fct_order_items`, `dim_products`, `dim_date`, `dim_users` **SCD Type 2** с детекцией изменений по 5 атрибутам и суррогатным ключом `user_sk`).
- **`mart`** – 18 витрин: 5 dim-view, 4 incremental-факта (`delete+insert` по батчу), 9 materialized views (тяжёлые кросс-батчевые помечены `tag:mv_heavy` и обновляются в nightly/full-refresh).
- **`control`** – аудит прогонов `control.dbt_runs`, история DQ `control.dq_test_results` и витрины `control.v_dq_summary` / `control.v_dq_latest_failures`.

### Оркестрация, контракты и контур Data Quality

![Оркестрация, контракты и DQ](docs/diagrams/03_pipeline_orchestration_and_dq.png)

- **Контрактная оркестрация**: источник правды о загрузках – `raw.load_log`, о трансформациях – `control.dbt_runs`; каждый downstream-DAG проверяет upstream по фактическим таблицам перед запуском.
- **Побатчевый DQ-гейт свежести**: `dbt source freshness` проверяет `_load_dt` (warn 24 ч / error 48 ч) строго в разрезе текущего `_batch_num`, блокируя staging при протухшем батче.
- **Управляемая демонстрация SCD Type 2**: из-за инварианта `user_id % 30` в рабочем прогоне у каждого пользователя одна версия; сценарий закрытия версии «опоздавшим» заказом вынесен в воспроизводимый скрипт `scripts/demo_scd2.sh` ([docs/scd2_demo.md](docs/scd2_demo.md)).

---

## Дашборды BI (DataLens) и мониторинг (Grafana)

### DataLens – «Instacart DWH – Аналитика» (4 вкладки, 21 чарт)

| Вкладка 1 – Executive Overview | Вкладка 2 – Ассортимент и категории |
|---|---|
| ![Executive Overview](docs/images/datalens_tab1_executive_overview.png) | ![Ассортимент и категории](docs/images/datalens_tab2_assortment.png) |

| Вкладка 3 – Клиенты и удержание | Вкладка 4 – Market Basket Analysis |
|---|---|
| ![Клиенты и удержание](docs/images/datalens_tab3_customers_retention.png) | ![Market Basket Analysis](docs/images/datalens_tab4_market_basket.png) |

### Grafana – Наблюдаемость пайплайнов, инфраструктуры и алертов

| DWH & Pipeline Observability | Infrastructure Health |
|---|---|
| ![DWH & Pipeline Observability](docs/images/grafana_dwh_pipeline.png) | ![Infrastructure Health](docs/images/grafana_infrastructure_health.png) |

![Alerts Overview](docs/images/grafana_alerts_overview.png)

---

## Структура репозитория (`project/`)

```text
project/
├── .env.example                    # Шаблон единственного .env стека
├── pyproject.toml                  # Конфигурация ruff и pytest
├── .sqlfluff                       # Конфигурация sqlfluff (postgres + dbt templater)
├── data/
│   ├── data_preparation.py         # Разбиение CSV на 30 батчей (user_id % 30) и загрузка в MinIO
│   ├── profile_data.py             # Генерация HTML-профилей ydata-profiling
│   ├── requirements.txt            # Зависимости подготовки данных
│   └── requirements-profiling.txt  # Изолированные зависимости профилирования
├── infrastructure/
│   ├── docker-compose.yaml         # Корневой манифест (include под-стеков с env_file: ../.env)
│   ├── docker-compose-dwh-postgres.yaml
│   ├── docker-compose-s3minio.yaml
│   ├── docker-compose-airflow.yaml
│   ├── docker-compose-datalens.yaml / .override.yaml
│   ├── docker-compose-monitoring.yaml
│   └── monitoring/                 # Конфиги Prometheus, Alertmanager, Grafana (provisioning + JSON)
├── airflow/
│   ├── Dockerfile                  # Образ airflow-dbt:v3.3.2 (Airflow 3.3.2 + dbt 1.12.5)
│   ├── dags/                       # 5 активных *_v2 DAG-ов (batch_load, transform, dds, marts, orchestrator)
│   └── plugins/_shared/            # Общая библиотека DAG-ов (config, contract, dbt, dq, audit, utils)
├── dbt/
│   ├── profiles.yml                # Профиль подключения к dwh-postgres (env_var)
│   └── instacart_dwh/              # 28 моделей (staging/dds/mart), макросы, ~282 теста, README
├── bi/
│   ├── provision_datalens.py       # Идемпотентное создание connection и 9 датасетов
│   ├── provision_datalens_dashboards.py  # Создание 21 чарта и 4-вкладочного дашборда
│   ├── export_datalens_workbook.py # Экспорт workbook с проверкой маскирования секретов
│   └── exports/instacart-dwh-workbook.json
├── scripts/
│   ├── init.sql                    # DDL схем raw/staging/dds/mart/control, таблиц, view и роли datalens_ro
│   ├── run_full_pipeline.sh        # Полный прогон 30 батчей + финальный full_refresh marts
│   ├── smoke_dbt.sh                # Локальный smoke-контур на БД instacart_smoke (~1 мин)
│   ├── demo_scd2.sh                # Воспроизводимая демонстрация закрытия версии SCD2
│   ├── ci_smoke_dbt.sh             # Интеграционный smoke-скрипт для GitHub Actions
│   └── ci_docs_site.sh             # Сборка статического сайта документации для GitHub Pages
├── tests/
│   ├── unit/                       # 134 unit-теста (_shared, data/utils, DagBag всех 5 DAG-ов)
│   ├── fixtures/                   # Синтетические фикстуры для smoke, CI и SCD2-демо
│   └── ci/                         # Закреплённые requirements для CI-джобов
└── docs/                           # Архитектура, бизнес-требования, карточки, профили, диаграммы, скриншоты
```

---

## Быстрый старт (Quick Start)

### Предварительные требования

- Docker Engine + Docker Compose v2 (для полного стека с DataLens и мониторингом рекомендуется от 16 GB RAM).
- Python 3.11+ (для скриптов подготовки данных и provisioning BI).
- Исходный датасет [Instacart Market Basket Analysis](https://www.kaggle.com/datasets/yasserh/instacart-market-basket-analysis) с Kaggle (файлы `aisles.csv`, `departments.csv`, `products.csv`, `orders.csv`, `order_products__prior.csv`, `order_products__train.csv`).

### Шаг 1. Клонирование и настройка `.env`

```bash
git clone https://github.com/AlexNika/2026-06-otus-de-nikolaev.git
cd 2026-06-otus-de-nikolaev/project
cp .env.example .env
```

Заполните обязательные переменные в `project/.env`:
- креды DWH (`INSTACART_DATASOURCE_DBNAME=instacart`, `INSTACART_DATASOURCE_USERNAME=instacart` – по умолчанию `instacart`, синхронно с `ALTER DEFAULT PRIVILEGES FOR ROLE instacart` в `scripts/init.sql`, `INSTACART_DATASOURCE_PASSWORD`);
- креды MinIO (`S3_ROOT_USER`, `S3_ROOT_PASSWORD`, `S3_REGION=us-east-1`);
- ключи и креды Airflow (`FERNET_KEY`, `AIRFLOW__API_AUTH__JWT_SECRET`, `_AIRFLOW_WWW_USER_USERNAME`, `_AIRFLOW_WWW_USER_PASSWORD`, `AIRFLOW_UID`, `AIRFLOW_GID`, `DBT_PROFILES_DIR=/opt/dbt`):
  - `FERNET_KEY` обязан быть валидным 32-байтным urlsafe base64-ключом: `python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` (или `openssl rand -base64 32 | tr '+/' '-_'`);
  - `AIRFLOW__API_AUTH__JWT_SECRET` – любая криптостойкая строка, например `openssl rand -hex 32`;
- обязательные списки upstream-DAG-ов:
  - `DDS_UPSTREAM_DAG_IDS=instacart_transform_v2`
  - `MARTS_UPSTREAM_DAG_IDS=instacart_dds_transform_v2`
- параметры DataLens (`UI_PORT=8088`, `AUTH_ADMIN_PASSWORD`, `INSTACART_DATALENS_RO_PASSWORD=datalens_ro_secret`).

> **Важно**: файл `project/.env` – единственный `.env` стека. Не создавайте отдельный `.env` в `project/infrastructure/` и не объявляйте переменные `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_HOST` / `POSTGRES_PORT` (они зарезервированы служебной БД DataLens).

### Шаг 2. Запуск инфраструктуры

```bash
cd infrastructure
# Базовый стек: PostgreSQL DWH + MinIO + Airflow (инициализирует БД, Connections и dbt deps)
docker compose up -d

# Подключить мониторинг (Prometheus, Grafana, Alertmanager, экспортеры)
docker compose --profile monitoring up -d

# Подключить BI (DataLens open-source, 9 контейнеров)
docker compose --profile datalens up -d
```

При первом старте `dwh-postgres` автоматически накатывает `scripts/init.sql`, а `airflow-init` создаёт Connections (`dwh_postgres`, `minio_s3`) и выполняет `dbt deps`.

> **Примечание по первому старту DataLens**: на чистом volume `datalens-temporal` может завершиться с `exited (1)` во время первичной инициализации `datalens-postgres` – это штатная гонка первого старта; лечится `docker start datalens-temporal` и повторным `docker compose --profile datalens up -d` (подробнее – [docs/datalens.md](docs/datalens.md) §1).

### Шаг 3. Подготовка батчей и загрузка в MinIO

Поместите 6 исходных CSV-файлов Kaggle в `project/data/raw/`, установите зависимости в виртуальное окружение и запустите разбиение на 30 батчей с загрузкой в MinIO:

```bash
cd ..   # возврат в project/
python -m venv .venv
source .venv/bin/activate          # на Windows: .venv\Scripts\activate
pip install -r data/requirements.txt

python -m data.data_preparation    # разбиение на batch_00..batch_29 + заливка в MinIO
```

Если батчи уже сформированы локально в `data/batches/`, повторную заливку в MinIO можно выполнить без переразбиения: `python -m data.data_preparation --upload-only`.

### Шаг 4. Запуск ETL-пайплайна в Airflow

1. Откройте Airflow UI: <http://localhost:8080>, снимите с паузы все 5 `*_v2` DAG-ов.
2. **Пробный прогон одного батча**: запустите `instacart_orchestrator_v2` с конфигурацией:
   ```json
   {"batch_num": 0, "start_from": "batch_load"}
   ```
3. **Полный прогон всех 30 батчей + финальный `full_refresh` витрин**:
   ```bash
   bash scripts/run_full_pipeline.sh
   ```

### Шаг 5. Provisioning дашбордов DataLens и открытие интерфейсов

```bash
set -a && source .env && set +a
python3 bi/provision_datalens.py             # Workbook, Connection (datalens_ro) и 9 датасетов
python3 bi/provision_datalens_dashboards.py  # 21 чарт и 4-вкладочный дашборд
```

| Сервис | URL по умолчанию | Назначение |
|---|---|---|
| **Airflow UI** | <http://localhost:8080> | Оркестрация DAG-ов, логи и статусы прогонов |
| **DataLens UI** | <http://localhost:8088> | Аналитический дашборд «Instacart DWH – Аналитика» |
| **Grafana** | <http://localhost:3000> | 3 дашборда: пайплайны/DQ, инфраструктура, алерты |
| **Prometheus** | <http://localhost:9090> | Метрики и 8 правил алертинга |
| **Alertmanager** | <http://localhost:9093> | Маршрутизация и ингибиция алертов |
| **MinIO Console** | <http://localhost:9001> | S3-хранилище (`instacart-bucket`) |
| **DWH PostgreSQL** | `localhost:5433` | Прямой SQL-доступ к БД `instacart` |

### Быстрая проверка без скачивания Kaggle CSV

Проверить DDL, все 28 моделей dbt, свежесть, бизнес-тесты, персистенцию DQ и механику SCD Type 2 можно на встроенных мини-фикстурах (~1–2 мин, без 33.8M CSV):

```bash
bash scripts/smoke_dbt.sh    # smoke-контур на изолированной БД instacart_smoke
bash scripts/demo_scd2.sh    # управляемое закрытие версии в dds.dim_users
```

---

## Документация проекта

- [docs/architecture.md](docs/architecture.md) – технический дизайн, разделение сред (Rigel / Algol), оптимизации и замеры финального прогона.
- [docs/business_requirements.md](docs/business_requirements.md) – бизнес-контекст, стейкхолдеры, словарь метрик, FR/NFR и ограничения источника.
- [docs/data_cards.md](docs/data_cards.md) – эталонные карточки данных (Data Cards / Data Contracts), SLA свежести и ожидания по пропускам.
- [docs/data_profiles/README.md](docs/data_profiles/README.md) – HTML-отчёты профилирования `ydata-profiling` на полных данных.
- [docs/scd2_demo.md](docs/scd2_demo.md) – инструкция и сценарий демонстрации SCD Type 2.
- [docs/datalens.md](docs/datalens.md) – архитектура однокорневых датасетов, политика мер, дашборды и экспорт BI.
- [infrastructure/monitoring/README.md](infrastructure/monitoring/README.md) – метрики, custom SQL queries, дашборды Grafana и правила алертинга.
- [docs/ci_cd.md](docs/ci_cd.md) – контур GitHub Actions, GitHub Pages и защита ветки `master`.
- [dbt/instacart_dwh/README.md](dbt/instacart_dwh/README.md) – подробное описание всех 28 моделей dbt, макросов и ~282 тестов.
- [tests/README.md](tests/README.md) – unit-тесты, синтетические фикстуры и локальные репетиции CI.
- [docs/instacart_dwh_defense.pptx](docs/instacart_dwh_defense.pptx) – презентация к защите выпускного проекта (11 слайдов).
