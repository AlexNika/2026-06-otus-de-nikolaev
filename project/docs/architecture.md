# Архитектура и бизнес-требования (черновик для проекта OTUS)

> **Статус документа**: черновой каркас на основе аудита существующего кода. После добавления новых витрин, контура Data Quality, Prometheus/Grafana и дашбордов DataLens документ будет актуализирован и дополнен схемами `draw.io` (`docs/diagrams/`).

---

## 1. Бизнес-контекст и цели

**Тема проекта**: Разработка DWH и аналитических витрин для сети супермаркетов (на данных Instacart Market Basket Analysis).

**Проблема**: сеть супермаркетов / сервис доставки продуктов накапливает миллионы заказов и десятки миллионов позиций в корзинах. Сырые транзакционные выгрузки непригодны для оперативной аналитики: запросы по десяткам миллионов строк выполняются долго, отсутствуют единые определения метрик (Reorder Rate, размер корзины, когорты, кросс-продажи), не контролируется качество входящих данных.

**Цель**: построить воспроизводимое, идемпотентное, тестируемое и наблюдаемое Data-Driven решение полного цикла (Ingestion → DWH → Marts → DQ → Observability → BI) для ответа на ключевые бизнес-вопросы.

### Основные стейкхолдеры и бизнес-вопросы

| Стейкхолдер | Бизнес-вопросы | Целевые витрины (`mart.*`) |
|---|---|---|
| **Операционный директор / Логистика** | В какие дни недели и часы пиковая нагрузка на сборку и доставку? Как меняется средний размер корзины в будни и выходные? | `fct_hourly_order_patterns`, `fct_daily_orders_kpi`, `fct_orders_enriched` |
| **Категорийный менеджер** | Какие департаменты и полки формируют основной объём? Какие товары покупают чаще всего, а какие — чаще всего повторно? Что кладут в корзину первым (якорные товары)? | `fct_department_summary`, `fct_aisle_summary`, `fct_product_popularity`, `fct_reorder_summary`, `fct_cart_position_analysis` |
| **Маркетолог / CRM** | Какие сегменты клиентов существуют? Как растёт размер корзины по мере лояльности клиента? Как ведёт себя когортное удержание? | `dim_users`, `fct_user_order_history`, `fct_user_retention`, `fct_user_segments` |
| **Продуктовый аналитик / Мерчендайзинг** | Какие товары чаще всего покупают вместе для кросс-продаж и рекомендаций «с этим товаром берут»? | `fct_product_cooccurrence` (`support`, `confidence`, `lift`) |
| **Инженер данных / Поддержка** | Все ли батчи загружены без потерь? Сколько длится пайплайн? Проходят ли тесты качества данных? Хватает ли ресурсов БД? | `raw.load_log`, `control.dbt_runs`, `control.dq_test_results` *(план)*, Grafana |

---

## 2. Характеристика источника данных и допущения

- **Источник**: Kaggle — *Instacart Market Basket Analysis*.
- **Объём** (после фильтрации `eval_set = 'test'`):
  - `orders`: ~3.35 млн заказов;
  - `order_products` (`prior` + `train`): ~33.8 млн строк;
  - `users`: ~206 тыс. уникальных пользователей;
  - `products`: ~49.7 тыс. товаров, `aisles`: 134 полки, `departments`: 21 департамент.
- **Ключевые архитектурные допущения**:
  1. **Фильтрация `eval_set = 'test'`**: у тестовых заказов в исходном датасете отсутствует состав корзины, поэтому они исключаются при подготовке батчей (`data/data_preparation.py`).
  2. **Инкрементальная эмуляция (`user_id % 30`)**: датасет детерминированно разбит на 30 батчей (`batch_00`..`batch_29`). Все заказы одного пользователя гарантированно попадают в один батч — это обеспечивает корректность инкрементальной сборки `dds.dim_users` (SCD2) и оконных функций в `mart.fct_user_order_history`.
  3. **Синтетические даты (`order_date`)**: в исходном датасете нет календарных дат, только относительные `days_since_prior_order`, `order_dow`, `order_hour_of_day`. В `staging.stg_orders` даты восстанавливаются от якорной даты `order_anchor_date` (`2026-01-15`) обратным кумулятивным суммированием `days_since_prior_order`. *Следствие*: временной диапазон сжат к якорной дате, и когортный `retention_rate` близок к 1.0 (витрина демонстрирует механику когортного расчёта, а не естественный отток).
  4. **Отсутствие цен/выручки**: в датасете нет стоимостных показателей, поэтому аналитика строится на натуральных метриках (заказы, позиции, размер корзины, Reorder Rate, охват аудитории).

---

## 3. Техническая архитектура и стек

### Компоненты системы

| Слой / Функция | Технология | Роль в системе |
|---|---|---|
| Подготовка источника | Python 3, Pandas (chunking), boto3 | Потоковое разбиение CSV на 30 батчей и заливка в S3 |
| Объектное хранилище (Data Lake / Landing) | MinIO (`pgsty/minio:latest`) | Хранение `reference/` и `batches/batch_00..29/` |
| Целевое DWH | PostgreSQL 16.11 (`dwh-postgres`) | Слои `raw`, `staging`, `dds`, `mart`, аудит `control` |
| Трансформации и DQ | dbt-core 1.12.5 + dbt-postgres 1.11.0 + `dbt_utils` + `ydata-profiling` *(план)* | SQL-модели, инкрементальность, SCD2, тесты качества, свежесть, профилирование и эталонные карточки данных |
| Оркестрация | Apache Airflow 3.3.2 (`CeleryExecutor` + Redis + Postgres) | 4 послойных `*_v2` DAG-а + сквозной оркестратор |
| BI и визуализация | DataLens Open Source (Docker profile `datalens`) | Датасеты и дашборды поверх `mart.*` |
| Мониторинг *(план)* | Prometheus + Grafana + Postgres/StatsD экспортеры | Метрики инфраструктуры, пайплайнов и Data Quality |
| CI/CD *(план)* | GitHub Actions | Линтинг Python/SQL, валидация compose, unit-тесты, интеграционный `dbt build` на синтетической фикстуре, публикация `dbt docs` |

### Архитектура слоёв DWH

```text
Kaggle CSV ──▶ data_preparation.py ──▶ MinIO (instacart-bucket: reference/, batches/)
                                              │
                                              ▼  [Airflow: instacart_batch_load_v2]
                                    PostgreSQL: raw.*
                                    (+ raw.load_log, Airflow Variable)
                                              │
                                              ▼  [Airflow: instacart_transform_v2]
                                    PostgreSQL: staging.*  (5 views, очистка + синтез order_date)
                                              │
                                              ▼  [Airflow: instacart_dds_transform_v2]
                                    PostgreSQL: dds.*      (Star Schema: 2 incremental facts + 3 dims, вкл. SCD2 dim_users)
                                              │
                                              ▼  [Airflow: instacart_marts_transform_v2]
                                    PostgreSQL: mart.*     (5 dim views + 4 incremental facts + 9 materialized views)
                                              │
                      ┌───────────────────────┴───────────────────────┐
                      ▼                                               ▼
              DataLens (BI)                               Prometheus + Grafana (план)
        (бизнес-дашборды на mart.*)                  (инфраструктура + control.* + DQ)
```

### Ключевые инженерные решения
- **Атомарность и идемпотентность загрузки `raw`**: скачивание из MinIO и потоковая подготовка CSV выполняются до открытия транзакции; `DELETE WHERE _batch_num = N` + `COPY FROM STDIN` + запись в `raw.load_log` выполняются в одной транзакции.
- **Контрактная оркестрация**: каждый downstream DAG проверяет не только Airflow Variable `instacart_last_batch`, но и фактический источник правды — `raw.load_log` и статус upstream-прогона в `control.dbt_runs`. Сквозной оркестратор (`instacart_orchestrator_v2`) использует `deferrable=True`, `fail_when_dag_is_paused=True`, per-stage таймауты (1/2/2/9 ч) и параметр `start_from`.
- **Гибридная материализация `mart`**: детальные факты — `incremental (delete+insert)` с индексами через макрос `ensure_index`; кросс-батчевые витрины — `materialized_view` с уникальными индексами; справочники — `view`.
- **Единый источник конфигурации**: единственный `project/.env` подключается через `include[].env_file` в `infrastructure/docker-compose.yaml` без конфликта с внутренними переменными DataLens.

### Топология развёртывания и цикл разработки

| Контур | Хост / ОС | Ресурсы | Назначение |
|---|---|---|---|
| **Рабочая инфраструктура (Full DWH Stack)** | Сервер **MS-01** (MinisForum MS-01, Ubuntu Server 24.04.5) | Intel Core i9 (24 потока), 64 GB RAM | Постоянная работа Docker-стека (`dwh-postgres`, `s3minio`, `airflow-*`, `datalens`), полный прогон 30 батчей (33.8M строк) и аналитические витрины |
| **Среда разработки и локальных проверок** | Локальный ПК **Rigel** (Windows 11 + Docker в WSL2) | Intel Core i5-8500 (6 CPU), 32 GB RAM (WSL2 VM: 6 CPU / 16 GB) | Разработка DAG-ов/SQL/тестов, локальный запуск `testcontainers`, unit-тестов и smoke-скриптов (`scripts/smoke_dbt.sh` на `instacart_smoke`) |

- **Доставка кода на сервер**: изменения разрабатываются и проверяются локально на Rigel, проходят Pull Request и merge в `master`, после чего доставляются на MS-01 через `git pull`.
- **Тюнинг PostgreSQL / dbt на MS-01** (в локальном серверном `.env`): `shared_buffers=16GB`, `effective_cache_size=32GB`, `work_mem=128MB`, `maintenance_work_mem=4GB`, `shm_size=8gb`, `max_parallel_workers=12`, `max_parallel_workers_per_gather=4`, `DBT_THREADS=4`.
- **Замеры полного прогона на MS-01 (30 батчей, 3.35M заказов / 33.82M позиций)**:
  - Загрузка батча в `raw.*` (`COPY` из MinIO): **5.66 с** в среднем (весь `batch_load` DagRun — **9.9 с**).
  - Послойные per-batch трансформации + тесты: `staging` **29.4 с**, `dds` **58.2 с**, `mart` (без `tag:mv_heavy`) **33.4 с** в среднем.
  - Финальный `full_refresh` всех 18 витрин `mart.*` (включая 6 тяжёлых `tag:mv_heavy`) + 161 dbt-тест на 33.82M строках: **129.8 с** (сборка моделей — **97.6 с**, тесты — **25.2 с**; `fct_product_cooccurrence` — **75.9 с** против **16м 05с** на WSL2, ускорение **×12.7**).

---

## 4. Запланированные диаграммы (`draw.io`)

В каталоге `project/docs/diagrams/` к защите планируется подготовить 3 схемы (`.drawio` + экспорт `.png`):
1. `01_high_level_architecture.drawio` — общая компонентная архитектура (контейнеры, сети, порты, потоки данных, BI и мониторинг).
2. `02_dwh_data_model.drawio` — ER-схема слоёв `raw` → `staging` → `dds` → `mart` с указанием типов материализации и ключей.
3. `03_pipeline_orchestration_and_dq.drawio` — схема работы `instacart_orchestrator_v2`, контрактов между DAG-ами (`raw.load_log`, `control.dbt_runs`, `control.dq_test_results`) и точек контроля качества данных.
