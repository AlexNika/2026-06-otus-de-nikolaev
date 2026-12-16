# Архитектура решения

**Проект**: «Разработка DWH и аналитических витрин для сети супермаркетов (на данных Instacart)» – выпускной проект курса OTUS Data Engineer.

Документ описывает технический дизайн: компоненты, слои DWH, оркестрацию и контракты, контуры Data Quality / BI / мониторинга / CI-CD, среды развёртывания и замеры полного прогона. Бизнес-контекст, стейкхолдеры и требования – в [business_requirements.md](business_requirements.md); контракты данных – в [data_cards.md](data_cards.md).

**Статус**: актуально на 16.12.2026 – все контуры реализованы (загрузка, трансформации, DQ, мониторинг, BI, CI/CD); выполнен финальный полный прогон 30 батчей (§9).

---

## 1. Общая архитектура (High-Level)

![Общая архитектура решения](diagrams/01_high_level_architecture.png)

Исходники диаграмм: [diagrams/](diagrams/) (`.drawio` + экспорт `.png` / `.svg`, регенерация – §12).

### Компоненты системы

| Слой / функция | Технология | Роль в системе |
|---|---|---|
| Подготовка источника | Python 3 + pandas (chunking) + boto3 (`data/data_preparation.py`) | Фильтр `eval_set='test'`, разбиение на 30 батчей (`user_id % 30`), заливка в S3 |
| Объектное хранилище (landing) | MinIO (`pgsty/minio:latest`), порты 9000 / 9001 | Bucket `instacart-bucket`: `reference/` + `batches/batch_00..29/` |
| Целевое DWH | PostgreSQL 16.11 (`dwh-postgres`, хост-порт 5433 → 5432, БД `instacart`) | Слои `raw`, `staging`, `dds`, `mart`; аудит и DQ – `control` |
| Трансформации и DQ | dbt-core 1.12.5 + dbt-postgres 1.11.0 + `dbt_utils` 1.4.1 | 28 SQL-моделей, ~282 теста, source freshness, инкрементальность, SCD2 |
| Профилирование | `ydata-profiling` (`data/profile_data.py`) | 7 HTML-профилей + эталонные карточки данных |
| Оркестрация | Apache Airflow 3.3.2 (CeleryExecutor, Redis 7.2, Postgres 16 метаданных), UI :8080 | 4 послойных `*_v2` DAG-а + сквозной оркестратор; кастомный образ `airflow-dbt:v3.3.2` |
| BI | DataLens open-source v2.9.0 (profile `datalens`, 9 контейнеров), UI :8088 | 9 датасетов, дашборд 4 вкладки / 21 чарт поверх `mart.*` через роль `datalens_ro` |
| Мониторинг | Prometheus v3.5.0 (:9090) + Grafana 12.1.0 (:3000) + Alertmanager v0.28.1 (:9093) | Метрики инфраструктуры, пайплайнов и DQ; 3 дашборда, 8 правил алертинга |
| Экспортеры | postgres-exporter v0.17.1 (custom SQL), statsd-exporter v0.28.0, MinIO `/metrics`, cAdvisor v0.52.1 | Системные и прикладные метрики (load_log / dbt_runs / dq_test_results) |
| CI/CD | GitHub Actions + GitHub Pages | 7 обязательных проверок на PR; публикация dbt docs, профилей и карточек |

### Ключевые инженерные решения

- **Атомарность и идемпотентность загрузки `raw`**: скачивание из MinIO и подготовка CSV – до открытия транзакции; `DELETE WHERE _batch_num = N` + `COPY` + запись в `raw.load_log` – один commit. «Половина батча» невозможна.
- **Контрактная оркестрация**: downstream-DAG проверяет upstream по фактическим таблицам (`raw.load_log`, `control.dbt_runs`), а не по Airflow Variable (Variable – подсказка last-write-wins).
- **Гибридная материализация `mart`**: детальные факты – `incremental (delete+insert)` по батчу; кросс-батчевые агрегаты – `materialized_view`; справочники – `view`. Тяжёлые MV (`tag:mv_heavy`) исключены из per-batch прогона.
- **Единый источник конфигурации**: единственный `project/.env` подключается через `include[].env_file` корневого compose; внутренние переменные DataLens (`POSTGRES_*`) не конфликтуют с DWH (`INSTACART_DATASOURCE_*`).
- **Доставка кода только через git**: разработка на Rigel → PR → CI → merge `master` → `git pull` на Algol.

## 2. Модель данных и слои DWH

![Модель данных DWH](diagrams/02_dwh_data_model.png)

| Слой | Объекты | Материализация | Назначение |
|---|---|---|---|
| `raw` | `orders`, `order_products`, `products`, `aisles`, `departments`, `load_log` | таблицы (COPY) | Сырые данные + lineage (`_batch_num`, `_file_name`, `_load_dt`, `_source`) и журнал загрузок |
| `staging` | `stg_orders`, `stg_order_products`, `stg_products`, `stg_aisles`, `stg_departments` | 5 views | Очистка, типизация, синтез `order_date` от якоря; 1:1 к raw |
| `dds` | `fct_orders`, `fct_order_items`, `dim_users` (SCD2), `dim_products`, `dim_date` | 2 incremental + SCD2 incremental + 2 table | Star Schema – ядро DWH с историчностью профиля пользователя |
| `mart` | 5 dim-view + 4 incremental-факта + 9 materialized views | гибрид | Витрины для BI: обогащённые факты, агрегаты, сегменты, когорты, cooccurrence |
| `control` | `dbt_runs`, `dq_test_results`, `v_dq_summary`, `v_dq_latest_failures` | таблицы + views | Аудит прогонов и история DQ (пишется Airflow, читается Grafana) |

Особенности модели:

- **SCD Type 2 (`dds.dim_users`)**: `user_sk = md5(user_id|valid_from)`, интервалы `[valid_from, valid_to)`, ровно одна `current_flag = true` на пользователя; детекция изменений – `IS DISTINCT FROM` по 5 атрибутам (lineage `src_batch_num` не участвует). Границы версий – по датам заказов, не по времени загрузки. На полных данных закрытых версий 0 по построению инварианта `user_id % 30`; управляемое демо закрытия – [scd2_demo.md](scd2_demo.md).
- **Синтетические даты**: `staging.stg_orders.order_date` = якорь `var('order_anchor_date', '2026-01-15')` минус кумулятивная `days_since_prior_order`; `dds.dim_date` – размах ± `var('dim_date_padding_days', 365)`. Следствия (retention ≈ 1.0, recency = 0) документированы в [data_cards.md](data_cards.md).
- **Схемы dbt**: макрос `generate_schema_name` отдаёт имена буквально (`staging` / `dds` / `mart`) без префикса target-схемы; `dim_products_current` / `dim_users_current` имеют alias `dim_products` / `dim_users`.
- **Индексы и статистика**: макрос `ensure_index` обходит баг dbt-postgres с `CREATE INDEX IF NOT EXISTS` при rename-танце `__dbt_backup`; `ANALYZE` – post_hook крупных моделей (корректные кардинальности планировщика).
- **Безопасность BI**: роль `datalens_ro` – SELECT только на `mart` (+ `control.v_dq_summary` / `v_dq_latest_failures`); `ALTER DEFAULT PRIVILEGES` покрывает будущие объекты dbt после full-refresh.

## 3. Оркестрация и контракты

![Оркестрация, контракты и DQ](diagrams/03_pipeline_orchestration_and_dq.png)

| DAG | Назначение | Ключевые особенности |
|---|---|---|
| `instacart_batch_load_v2` | MinIO → `raw.*`, один батч за прогон | Атомарная транзакция; count-сверка с CSV; публикация Variable `instacart_last_batch` |
| `instacart_transform_v2` | Freshness-гейт + staging | `check_source_freshness` побатчево (error блокирует); тесты staging + source |
| `instacart_dds_transform_v2` | staging + dds (SCD2) | Контракт с transform через `control.dbt_runs` (env `DDS_UPSTREAM_DAG_IDS`) |
| `instacart_marts_transform_v2` | Витрины mart | per-batch: `tag:mart --exclude tag:mv_heavy`; `full_refresh=true` – все 18 моделей + все тесты |
| `instacart_orchestrator_v2` | Сквозной прогон одного батча | `start_from` ∈ {batch_load, transform, dds, marts}; deferrable-триггеры; таймауты 1/2/2/9 ч |

Контракты и аудит:

- **Источник правды о загрузках** – `raw.load_log` (SUCCESS-строка батча); Variable `instacart_last_batch` – лишь подсказка о последнем батче (last-write-wins, сверяется с журналом и `loaded_at`).
- **Upstream-контракт трансформаций** – последняя строка upstream-DAG в `control.dbt_runs` со статусом SUCCESS для батча N; списки upstream-DAG – обязательные env без дефолтов в коде.
- **Аудит** – задача `log_dbt_result` (`TriggerRule.ALL_DONE`) пишет итог в `control.dbt_runs` даже при падении этапа; `fail_if_audit_failed` переводит DagRun в `failed` (в Airflow 3 статус DagRun определяется leaf-задачами, и без этого падение маскировалось).
- **DQ-история** – `_shared/dq.py` парсит `run_results.json` / `manifest.json` и пишет `control.dq_test_results` до проверки returncode (провалы тоже в истории); идемпотентность DELETE+INSERT по `(dag_id, run_id)`; per-DAG `--target-path target/<dag_id>` против гонки за артефакты.
- **Оркестратор**: обрыв триггера по `execution_timeout` не останавливает дочерний DagRun – перед повтором нужно дождаться его завершения (`max_active_runs=1` у детей). Полный прогон всех 30 батчей автоматизирован скриптом `scripts/run_full_pipeline.sh` (цикл оркестратора + финальный `full_refresh` marts).

## 4. Контур Data Quality

1. **Загрузка (raw)**: атомарность транзакции, count-сверка с CSV, непустота справочников, журнал загрузок.
2. **Свежесть**: `dbt source freshness` по `_load_dt` побатчево (`freshness.filter` по `_batch_num`), warn 24 ч / error 48 ч; error блокирует staging. Побатчевость принципиальна: whole-layer `max()` маскировал протухший батч свежим.
3. **dbt-тесты (~282)**: generic (unique / not_null / relationships / accepted_values / диапазоны) + сингулярные бизнес-правила: `days_since_prior_order` (NULL строго при `order_number=1`), отсутствие «пустых» заказов, reconciliation raw→staging→dds→mart, глобальный reorder rate, когорты retention, тождество lift в замкнутой форме, инварианты SCD2, инвариант одного батча на пользователя.
4. **Персистенция и наблюдаемость**: `control.dq_test_results` → `v_dq_summary` (pass rate по прогон×слой) / `v_dq_latest_failures` → Grafana и алерты `DqTestFailed` / `DqTestError`.
5. **Профилирование**: `data/profile_data.py` (ydata-profiling) – 7 HTML-отчётов в [data_profiles/](data_profiles/README.md) + эталонные карточки [data_cards.md](data_cards.md); детерминированный сэмпл (seed 0.42) для больших таблиц.
6. **Демо SCD2**: `scripts/demo_scd2.sh` – воспроизводимое закрытие версии «опоздавшим» заказом на изолированной БД ([scd2_demo.md](scd2_demo.md)).

## 5. BI (DataLens)

Open-source DataLens v2.9.0 (9 контейнеров, profile `datalens`). Workbook «Instacart DWH»: подключение через `datalens_ro`, **9 однокорневых датасетов** (мульти-рутовые деревья в v2.9.0 ломают запросы вне корня), дашборд «Instacart DWH – Аналитика» – 4 вкладки / 21 чарт:

1. **Executive Overview** – KPI-карточки, динамика заказов и корзины, pivot-градиент dow×час;
2. **Ассортимент и категории** – департаменты/полки, топ-20 товаров и реордеров, scatter позиция×reorder, товары «первой необходимости»;
3. **Клиенты и удержание** – сегменты, профиль сегментов, купол корзины по номеру заказа, когортная матрица;
4. **Market Basket Analysis** – топ пар по частоте и lift, совместные покупки по департаментам.

Политика мер: sum – только аддитивные счётчики; `unique_*` / rates / avg – измерения; join только 1:1 / N:1 без fanout; Top-N – фильтрами в БД (таймаут charts-engine 9.5 с). Provisioning и экспорт – скриптами `bi/provision_datalens.py`, `bi/provision_datalens_dashboards.py`, `bi/export_datalens_workbook.py` (идемпотентно по именам). Подробности и чеклист развёртывания – [datalens.md](datalens.md).

## 6. Мониторинг и алертинг

Prometheus (6 scrape-jobs, retention 15d) + Grafana (provisioning из git) + Alertmanager; профиль `monitoring` (statsd-exporter поднимается всегда – Airflow ждёт его healthy).

- **Дашборды Grafana (3)**: DWH & Pipeline Observability (загрузки, прогоны, DQ pass rate, объёмы), Infrastructure Health (PostgreSQL / MinIO / Airflow, 46 панелей), Alerts Overview (метрика `ALERTS`).
- **Правила алертинга (8)**: `DbtRunFailed`, `BatchLoadFailed` (pipeline, critical); `DqTestFailed` (critical), `DqTestError` (warning); `DwhPostgresDown`, `MinioDown`, `AirflowSchedulerDown` (critical), `MinioDegraded` (warning). Staleness-guard age < 24 ч против ложных срабатываний на архивных строках.
- **Прикладные метрики** – custom SQL postgres-exporter по `raw.load_log`, `control.dbt_runs`, `control.dq_test_results` (DISTINCT ON против дублей лейблов).
- Unit-тесты правил: `promtool test rules` – 13 сценариев. Подробности – [infrastructure/monitoring/README.md](../infrastructure/monitoring/README.md).

## 7. CI/CD

GitHub Actions (триггер только `project/**`): **7 обязательных проверок** на каждый PR – Python lint (ruff), SQL lint (sqlfluff two-pass против живого PostgreSQL 16), Compose validation всех профилей, Unit tests (134, включая DagBag всех 5 DAG-ов), DWH + dbt smoke (postgres:16 + синтетическая фикстура: full-refresh → incremental → SCD2), Airflow image build, Docs site build. Branch protection `master`: только PR, обязательные checks, запрет force-push.

CD: при merge в `master` – публикация на GitHub Pages (dbt docs + HTML-профили + карточки данных): <https://alexnika.github.io/2026-06-otus-de-nikolaev/>. Подробности – [ci_cd.md](ci_cd.md).

## 8. Среды развёртывания

| Контур | Хост / ОС | Ресурсы | Назначение |
|---|---|---|---|
| **Рабочая инфраструктура / полные прогоны** | Сервер **Algol** (Ubuntu Server 24.04.5) | Intel Core i9 (24 потока), 64 GB RAM | Постоянный Docker-стек (24 контейнера: DWH, Airflow, MinIO, DataLens, мониторинг), финальные прогоны 30 батчей |
| **Разработка и локальные проверки** | ПК **Rigel** (Windows 11 + Docker в WSL2) | Intel Core i5-8500 (6 CPU), 32 GB RAM; WSL2 VM: 6 CPU / 16 GB | Разработка DAG/SQL/тестов, smoke (`scripts/smoke_dbt.sh` на `instacart_smoke`), testcontainers, pytest/ruff, профилирование |

- **Доставка кода**: только через git (PR → CI → merge `master` → `git pull` на Algol).
- **Тюнинг PostgreSQL на Algol** (серверный `.env`): `shared_buffers=16GB`, `effective_cache_size=32GB`, `work_mem=128MB`, `maintenance_work_mem=4GB`, `shm_size=8gb`, `max_parallel_workers=12`, `max_parallel_workers_per_gather=4`, `DBT_THREADS=4`. Локальный профиль Rigel безопасен для 6 CPU / 16 GB (`shared_buffers=6GB`, `DBT_THREADS=2`).
- **Изоляция соседних проектов на Algol**: compose-команды строго с `-f /opt/instacart-dwh/project/infrastructure/docker-compose.yaml`; `docker system/volume/network prune` запрещены.

## 9. Замеры финального полного прогона (30 батчей, 33.8M строк)

Финальный прогон выполнен на Algol 16.12.2026 скриптом `scripts/run_full_pipeline.sh`: для каждого батча `batch_00..batch_29` – оркестратор со `start_from=batch_load` (загрузка → staging → dds → marts per-batch), затем финальный `instacart_marts_transform_v2` с `{"batch_num": 29, "full_refresh": true}` (все 18 витрин, включая 6 `mv_heavy`, и полный набор mart-тестов). Сквозное время прогона – **2 ч 07 м 28 с** (15:18:38–17:26:06 UTC), 31/31 DagRun SUCCESS.

| Метрика | Значение |
|---|---|
| Загрузка батча в `raw.*` (S3 download + подготовка CSV + `DELETE`/`COPY`, задача загрузки) | **6.84 с** в среднем (6.50–7.19 с) |
| Per-batch DagRun: transform / dds / marts (без `mv_heavy`) | **51.1 / 47.4 / 50.5 с** в среднем |
| Оркестратор на батч (сквозной DagRun) | **233.0 с** в среднем (макс. 238.6 с) |
| Финальный `full_refresh`: 18 моделей | **100.47 с** (`fct_product_cooccurrence` – **77.20 с**, `fct_order_items_enriched` – 50.83 с, `fct_cart_position_analysis` – 49.30 с) |
| Финальный `full_refresh`: 165 mart-тестов | **26.88 с** |
| Финальный `full_refresh` DagRun целиком | **134.5 с** |
| DQ-проверок за прогон (`control.dq_test_results`) | **7035** (raw 660 / staging 1080 / dds 1770 / mart 3525), **100% pass**, 0 fail/warn/error |
| `fct_product_cooccurrence` на WSL2 (Rigel) для сравнения | 16м 05с – ускорение на Algol **×12.5** |

Объёмы после прогона: БД `instacart` – **16 GB** (`raw` 5.6 GB, `dds` 5.0 GB, `mart` 5.0 GB, `control` 2.9 MB); `raw.orders` / `dds.fct_orders` / `mart.fct_orders_enriched` – **3 346 083**; `raw.order_products` / `dds.fct_order_items` – **33 819 106**; `dds.dim_users` – **206 209** текущих версий; `mart.fct_user_segments` – **206 209**; `mart.fct_product_cooccurrence` – **600 388** пар.

## 10. Производительность: ключевые оптимизации

- **`fct_product_cooccurrence`** (self-join, ~249 млн промежуточных пар): pre-hook `SET LOCAL work_mem='256MB'` (партиции HashAggregate 128 → 32, против temp spill), `shm_size` ≥ 4gb для DSM-сегментов parallel agg, tie-breaker в `ROW_NUMBER()`, lift в `numeric`; тег `mv_heavy` – REFRESH только nightly/full-refresh. Итог: 28м 18с → 16м 05с (WSL2) → 75.9 с (Algol).
- **`fct_orders_enriched` / `fct_user_order_history`**: предагрегация позиций по `order_id` из батч-среза (batch-индекс) вместо join по всему слою – EXPLAIN ANALYZE батча 0: 1970 → 1335 мс.
- **`fct_user_segments`**: incremental + `DISTINCT ON` вместо MV (~15 с/батч против ~7 мин); batch-индекс `fct_orders_enriched` против Seq Scan.
- **popularity / cart / aisle summary**: агрегация до join имён (cost 6.69M → 2.59M).
- **Планировщик**: `ANALYZE` post_hook на всех крупных моделях (без статистики кардинальности ошибались в разы → disk spill).
- **Против oversubscription**: `DBT_THREADS` и `max_parallel_workers_per_gather` калиброваны под CPU среды (2/2 на Rigel, 4/4 на Algol); таймауты heartbeat Airflow повышены против убийства задач под нагрузкой.

## 11. Ограничения и технический долг

- Синтетические даты и отсутствие цен – ограничения источника (§2, [business_requirements.md](business_requirements.md) §6).
- В логах DAG нет построчного прогресса длинных dbt-прогонов (вывод буферизуется до завершения); минимальное решение – live-стриминг stdout dbt.
- cAdvisor на Docker с containerd snapshotter отдаёт только root cgroup – панели контейнеров убраны с дашборда (scrape-job сохранён для хостов с overlay2).
- `REFRESH MATERIALIZED VIEW CONCURRENTLY` для ночного окна – задел (уникальные индексы уже есть).
- Прерывание триггера оркестратора по таймауту не останавливает дочерний DagRun – операционное правило описано в §3.

## 12. Диаграммы: состав и регенерация

Каталог [diagrams/](diagrams/): `01_high_level_architecture`, `02_dwh_data_model`, `03_pipeline_orchestration_and_dq` – каждая в трёх форматах (`.drawio` – исходник, `.png` – растр для README/презентации, `.svg` – вектор).

Экспорт из draw.io desktop (CLI):

```bash
draw.io -x -f png --scale 2 --border 10 -o 01_high_level_architecture.png 01_high_level_architecture.drawio
draw.io -x -f svg --border 10 -o 01_high_level_architecture.svg 01_high_level_architecture.drawio
```