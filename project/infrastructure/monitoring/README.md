# Мониторинг: Prometheus + Grafana + Alertmanager

Наблюдаемость инфраструктуры, DWH, ETL-пайплайнов и качества данных.
Алертинг: правила Prometheus (3 категории) + Alertmanager + дашборд Grafana.
Контракт имён метрик, на который опираются правила, – ниже.

## Состав и запуск

| Сервис | Образ | Порт на хосте | Профиль |
|---|---|---|---|
| Prometheus | `prom/prometheus:v3.5.0` | `9090` (`PROMETHEUS_PORT`) | `monitoring` |
| Grafana | `grafana/grafana:12.1.0` | `3000` (`GRAFANA_PORT`) | `monitoring` |
| postgres-exporter | `prometheuscommunity/postgres-exporter:v0.17.1` | – (внутри сети) | `monitoring` |
| statsd-exporter | `prom/statsd-exporter:v0.28.0` | `127.0.0.1:9125/udp` | **без профиля** |
| cAdvisor | `gcr.io/cadvisor/cadvisor:v0.52.1` | – (8080 внутри сети) | `monitoring` |
| Alertmanager | `prom/alertmanager:v0.28.1` | `9093` (`ALERTMANAGER_PORT`) | `monitoring` |

```bash
cd project/infrastructure
docker compose --profile monitoring up -d     # базовый стек + мониторинг
```

- **statsd-exporter поднимается всегда** (без профиля): Airflow отправляет метрики
  постоянно (`AIRFLOW__METRICS__STATSD_ON=true`), а резолв DNS в StatsClient
  одноразовый – при недоступном приёмнике Airflow молча деградирует до
  `NoStatsLogger` до рестарта. Поэтому Airflow ждёт `service_healthy` приёмника
  (healthcheck `wget :9102/metrics`), а не просто `service_started`.
- Grafana: `admin` / `GRAFANA_ADMIN_PASSWORD` (дефолт `admin`); включён анонимный
  **Viewer** (локальный стенд, read-only дашборды). datasource и дашборды
  provisioning'ом из `monitoring/grafana/provisioning/` – всё «из коробки».
- Prometheus: retention 15d, `--web.enable-lifecycle` (reload конфига через
  `POST /-/reload` – для обновления правил алертинга).
- MinIO: `MINIO_PROMETHEUS_AUTH_TYPE=public` в `docker-compose-s3minio.yaml`
  (локальный стенд), скрейпятся `/minio/v2/metrics/cluster` и `/minio/v2/metrics/bucket`.

## Источники метрик

### postgres-exporter: системные + custom SQL

Системные коллекторы (`pg_stat_database`, `pg_stat_activity`, `pg_locks`,
`pg_stat_bgwriter`, `pg_stat_user_tables`, `pg_settings_*`) – для Infrastructure Health.
Custom queries (`monitoring/postgres-exporter/queries.yaml`, флаг
`--extend.query-path`, в v0.17.1 помечен DEPRECATED, но иного механизма нет):

| Метрика (префикс `instacart_`) | Источник | Назначение |
|---|---|---|
| `db_size_size_bytes{datname}` | `pg_database_size` | размер БД |
| `schema_size_size_bytes{schema}` | `pg_class`/`pg_namespace` | размеры схем raw/staging/dds/mart/control |
| `table_stats_{rows_estimate,size_bytes}{schema,table_name}` | `pg_class` LEFT JOIN `pg_stat_user_tables` | объёмы слоёв включая MV: `n_live_tup` если >0, иначе `pg_class.reltuples` (без COUNT(*) по 33.8M) |
| `load_last_{success,duration_seconds,orders_loaded,order_products_loaded,age_seconds}{operation,batch_num,status}` | `raw.load_log`, DISTINCT ON (operation) | последняя загрузка/справочники |
| `load_batch_last_{duration_seconds,orders_loaded,order_products_loaded,finished_ts}{batch_num,status}` | `raw.load_log`, DISTINCT ON (batch_num) | последняя попытка каждого батча |
| `batches_loaded_{loaded_count,max_batch_num}` | `raw.load_log` | прогресс по 30 батчам |
| `load_failures_24h_failures` | `raw.load_log` | провалы загрузок за 24 ч |
| `dbt_last_run_{success,duration_seconds,age_seconds}{dag_id,run_id,status,batch_num}` | `control.dbt_runs`, DISTINCT ON (dag_id) | последний прогон каждого DAG |
| `dbt_run_history_{success,duration_seconds,finished_ts}{dag_id,run_id,status,batch_num}` | `control.dbt_runs`, DISTINCT ON (dag_id, run_id), LIMIT 50 | история прогонов |
| `dbt_failures_24h_failures{dag_id}` | `control.dbt_runs` | провалы dbt за 24 ч |
| `dq_latest_{tests_total,tests_passed,tests_failed,tests_warned,tests_error,pass_rate,age_seconds}{dag_id,layer,batch_num}` | `control.v_dq_summary`, DISTINCT ON (dag_id, layer) | pass rate последних прогонов |
| `dq_failures_latest_{failures,execution_time_sec,age_seconds}{dag_id,layer,test_name,model_name,status,batch_num}` | `control.v_dq_latest_failures` | провалы последнего прогона |
| `dq_history_{pass_rate,tests_total,tests_failed,checked_ts}{dag_id,layer,batch_num,run_id}` | `control.v_dq_summary`, LIMIT 50 | история pass rate |

Контракты, важные для алертинга и дашбордов:
- **DISTINCT ON обязателен**: повторные загрузки одного батча / ретраи аудит-задачи
  иначе плодят ряды с одинаковыми лейблами → postgres-exporter отдаёт HTTP 500
  («collected before with the same name and label values»).
- Запросы с `GROUP BY`/фильтром по нарушениям (`dbt_failures_24h`,
  `dq_failures_latest`) **не возвращают строк, когда нарушений нет** – метрика
  отсутствует. В PromQL использовать `sum(...) or vector(0)` / `absent()`.
- `load_last_success{operation="load_reference"}` = 0 при `status="skipped"` –
  это нормальный идемпотентный пропуск справочников, не авария.
- `n_live_tup` обнуляется после нечистого останова PostgreSQL 15+ (статистика в
  shared memory), поэтому `table_stats` берёт fallback `pg_class.reltuples`
  (персистится в каталоге и переживает crash); `ANALYZE` (dbt post_hook) уточняет
  обе оценки. `reltuples = -1` (never analyzed) clamp'ится в 0.
- **Таймзона**: `raw.load_log.started_at/finished_at` – `TIMESTAMP` naive UTC;
  все вычисления с ними в queries.yaml идут через `AT TIME ZONE 'UTC'` и не
  зависят от `TimeZone` БД/сессии. `control.*` – `TIMESTAMPTZ`, конвертация не нужна.
- **MinIO**: `minio_s3_requests_total{api}` – настоящий counter (rate корректен);
  `minio_s3_requests_incoming_total` и `waiting_total` – gauge мгновенной очереди,
  rate() по ним даёт артефакты counter-reset. На дашборде waiting вынесен на
  правую ось в штуках.
- **Единицы**: размеры – unit `bytes` (IEC, GiB/MiB) консистентно во всех панелях.

### Airflow → statsd-exporter

`AIRFLOW__METRICS__STATSD_ON=true`, host `statsd-exporter:9125`, prefix `airflow`,
allow-list `scheduler,executor,dagrun,dag,ti,pool,triggerer`
(дефолт Airflow уже `scheduler,executor,dagrun` – расширен для дашборда).
Маппинг (`monitoring/statsd-exporter/mappings.yml`) выносит `dag_id`/`task_id`/
`state` в лейблы: `airflow_ti_finish_total`, `airflow_task_duration_seconds`,
`airflow_dagrun_duration_seconds`, `airflow_executor`, `airflow_pool_slots`,
`airflow_scheduler_tasks`; прочее – дефолтным именем (`airflow_scheduler_heartbeat`,
`airflow_dag_processor_heartbeat`, `airflow_dag_processing_import_errors`).
Маппинги длительностей задач и пулов – `match_type: regex` (glob с двумя `*`
подряд давал backtracking warnings в логах).
Таймеры Airflow 3 приходят в мс, **statsd-exporter сам конвертирует в секунды**
(`_sum`/`_count` в секундах, делить на 1000 в PromQL не нужно).
Нюанс: `rate()` счётчика, первый sample которого уже содержит событие, равен 0 –
панели длительностей/частот заполняются начиная со следующего прогона DAG.

### cAdvisor – ограничение containerd snapshotter

Docker с containerd image store (`docker info` → `DriverStatus:
io.containerd.snapshotter.v1`) не имеет `overlayfs/layerdb`: cAdvisor не может
создать контейнеры и отдаёт только root cgroup – панели «Контейнеры Docker»
пустые. На хостах с классическим overlay2-store панели заполняются полностью.
Оба стенда проекта используют Docker с containerd snapshotter, поэтому
панели контейнеров удалены из JSON дашборда; scrape-job `cadvisor` оставлен
нетронутым – метрики доступны ad-hoc-запросами и на хостах с классическим
overlay2-store.
Фильтр `name=~"/?(dwh-postgres|s3minio|instacart-.*)"` действует **на скрейпе**
(`metric_relabel_configs: keep` в prometheus.yml) – серии соседних проектов
совмещённого хоста не копятся в TSDB; в Grafana тот же фильтр в панелях.
`--store_container_labels=false` снижает кардинальность (container_label_* не используются).

## Дашборды

JSON лежат в `monitoring/grafana/dashboards/`, provisioning обновляет их каждые
30 с (`allowUiUpdates: true` – правки в UI не перезаписывают файлы; изменения
фиксировать экспортом JSON обратно в репозиторий).

1. **`dwh_pipeline_observability.json`** (uid `instacart-dwh-pipeline`, home):
   загрузка батчей (прогресс 30, длительности, объёмы, провалы), прогоны dbt
   (последний прогон каждого DAG, staleness, история 50), DQ (pass rate по
   DAG×слой, счётчики fail+error/warn, таблица провалов, таблица истории
   pass rate), объёмы БД/схем/таблиц.
   Range-панели агрегированы (`min by (dag_id)` staleness, `avg by (dag_id, layer)`
   pass rate): смена `run_id`/`batch_num` в лейблах gauge-метрик не рвёт линии
   и не дублирует легенду; instant-панели и алерты работают с сырыми лейблами.
2. **`infrastructure_health.json`** (uid `instacart-infra-health`, 46 панелей):
   доступность таргетов, PostgreSQL (соединения, cache hit, блокировки,
   checkpoints, deadlocks, temp bytes, буферы), MinIO (здоровье, бакет,
   запросы, трафик, ёмкость), Airflow (heartbeats, import errors,
   executor/pool slots, частоты и длительности задач/DagRun).
   Панели контейнеров (cAdvisor) намеренно убраны с дашборда: Docker с
   containerd snapshotter отдаёт только root cgroup, и панели были бы пустыми.
   Scrape-job `cadvisor` и сервис сохранены – метрики собираются в TSDB для
   ad-hoc PromQL и хостов с классическим overlay2-store; JSON панелей
   восстанавливается из истории git.
3. **`alerts_overview.json`** (uid `instacart-alerts`): сводка
   firing/pending по severity, таблицы активных и ожидающих алертов, история
   firing по severity. Источник – встроенная метрика Prometheus `ALERTS`
   (`alertstate="firing"|"pending"`), поэтому дашборд работает даже без
   Alertmanager (правила оцениваются, `ALERTS` пишется всегда).

Финальные скриншоты всех трёх дашбордов (рабочий стенд, после полного
прогона 30 батчей, окно Last 24 hours): `docs/images/grafana_dwh_pipeline.png`,
`docs/images/grafana_infrastructure_health.png`,
`docs/images/grafana_alerts_overview.png` (viewport-снимки: склейка fullPage
в браузере ломается на длинных дашбордах). Оценки строк (`n_live_tup`) на
панелях объёмов могут отставать от фактических до завершения
ANALYZE/autovacuum после массовой загрузки – это особенность статистики
PostgreSQL, не потеря данных.

Технические колонки Prometheus (`__name__`, `instance`, `job`, `server`)
исключаются transformation'ом `organize` **до** `merge`: иначе `merge` не
склеивает ряды разных запросов (ключ соединения включает `__name__`).

## Алертинг

Правила Prometheus (`monitoring/prometheus/rules/instacart_alerts.yml`,
`rule_files` в `prometheus.yml`, mount `/etc/prometheus/rules`) + Alertmanager
(`monitoring/alertmanager/alertmanager.yml`) + дашборд Grafana `instacart-alerts`.
Три категории алертов: падение DAG/загрузок, провал DQ, недоступность сервисов.

| Алерт | Категория | Severity | Условие |
|---|---|---|---|
| `DbtRunFailed` | pipeline | critical | последний прогон активного `*_v2` DAG FAILED и ему < 24 ч (`dbt_last_run_success==0 and dbt_last_run_age_seconds<86400`) |
| `BatchLoadFailed` | pipeline | critical | последняя загрузка батча FAILED < 24 ч (`load_last_success{operation="load_batch"}==0 and age<86400`) |
| `DqTestFailed` | dq | critical | `dq_failures_latest_failures{status="fail"} > 0 and age<86400` (жёсткий провал; warn не critical) |
| `DqTestError` | dq | warning | `dq_latest_tests_error > 0 and age<86400` (тесты не выполнились, status=error) |
| `DwhPostgresDown` | availability | critical | `pg_up==0 or up{job="postgres"}==0` (БД или exporter недоступны) |
| `MinioDown` | availability | critical | `up{job="minio-cluster"}==0` (MinIO не отвечает на скрейп) |
| `MinioDegraded` | availability | warning | `minio_cluster_health_status==0` (доступен, но DEGRADED) |
| `AirflowSchedulerDown` | availability | critical | `rate(airflow_scheduler_heartbeat[5m])==0 or up{job="airflow-statsd"}==0` более 2 мин (scheduler мёртв ИЛИ приёмник метрик недоступен) |

Учтённые нюансы (см. «Контракты метрик» ниже):
- **Stale FAILED**: `dbt_last_run_success==0` зажигается и на архивной строке.
  Правило фильтрует активные `dag_id=~"instacart_.*_v2"` + guard `age_seconds<86400`
  (24 ч). Алерт сам гаснет при следующем успешном прогоне (DISTINCT ON берёт свежую
  строку). Tradeoff: постоянно падающий DAG без прогонов > 24 ч перестаёт алертить
  (покрывается отдельным staleness-алертом при необходимости).
- **load_reference skipped=0** – не авария: `BatchLoadFailed` только по
  `operation="load_batch"`.
- **Absent-метрики нарушений**: `dq_failures_latest_failures` отсутствует при чистом
  прогоне → `>0` корректно не срабатывает и гаснет (отдельный `or vector(0)` не нужен).
- **DQ status=fail + staleness**: `DqTestFailed` только по `status="fail"` (warn –
  не блокирующий, под critical не попадает); guard `age<86400` симметричен
  `DbtRunFailed` (старый провал без прогонов не алертит вечно). `DqTestError` – тот же guard.
- **rate heartbeat / потеря наблюдаемости**: при мёртвом scheduler счётчик замирает
  → `rate[5m]=0`; `for: 2m` гасит ложное срабатывание на старте приёмника (первый
  sample ещё не даёт rate). Если недоступен сам statsd-exporter (heartbeat absent),
  срабатывает второй путь `up{job="airflow-statsd"}==0` – потеря наблюдаемости
  scheduler тоже алертится, а не только видна на дашборде.

**Alertmanager**: route `group_by=[alertname,category]`, group_wait 30s,
group_interval 5m, repeat_interval 4h. Ингибиция: critical гасит warning с equal
`[category,service,dag_id,layer]` – точечно: `DqTestFailed`→`DqTestError` только в
том же DAG×слое, `MinioDown`→`MinioDegraded` для того же сервиса (у availability
dag_id/layer absent=absent). Receiver по умолчанию – **null** (без внешней отправки):
алерты видны в UI/API, секретов не требуется. Канал (webhook/email/Telegram –
нативный `telegram_configs` есть в v0.28.1) подключается правкой `alertmanager.yml`
(примеры в комментариях файла). Alertmanager НЕ интерполирует `.env` – секреты
вписываются в конфиг (не коммитить).

**Где смотреть**: Prometheus `http://localhost:9090/alerts`, Alertmanager
`http://localhost:9093`, Grafana `http://localhost:3000/d/instacart-alerts`.
Если Alertmanager недоступен, правила всё равно оцениваются, а firing-алерты
видны через метрику `ALERTS` (дашборд Grafana) – pipeline не ломается.

**Применение изменений**: `POST /-/reload` (`--web.enable-lifecycle`) или
пересоздание контейнера prometheus. Правила валидируются `promtool check rules`.

**Unit-тесты правил**: `monitoring/prometheus/tests/instacart_alerts_test.yml`
(`promtool test rules`) – 13 сценариев: fire/resolve, staleness-guard, v2-фильтр,
operation-фильтр, DQ status=fail (warn no-fire), absent DQ, rate heartbeat
(заморозка vs рост), потеря наблюдаемости (up{job=airflow-statsd}=0), оба пути
DwhPostgresDown (pg_up=0 и up{job=postgres}=0). Каталог `tests/` НЕ монтируется в
Prometheus (glob `rules/*.yml` не подхватывает тест как правило).
Запуск:
```bash
cd infrastructure/monitoring/prometheus
docker run --rm --entrypoint promtool -v "$PWD:/prom:ro" \
  prom/prometheus:v3.5.0 test rules /prom/tests/instacart_alerts_test.yml
```

## Верификация стека

- `docker compose config --quiet` – base / `--profile monitoring` / +datalens.
- Все 6 scrape-таргетов UP; PromQL-выражения панелей проверены instant-запросами
  к Prometheus (0 ошибок; пустые только легитимные – нет DQ-провалов).
- Сквозной прогон DAG: freshness-гейт, DQ-тесты записаны в
  `control.dq_test_results` (pass_rate=1), аудит в `control.dbt_runs`;
  метрики задач/DagRun видны в Prometheus.
- Маппинг statsd проверен синтетической UDP-инжекцией и реальным прогоном.
- Рендер дашбордов проверен в браузере (Grafana 12.1.0).

### Алертинг

- `promtool check rules` / `promtool check config` / `amtool check-config` – SUCCESS.
- `promtool test rules tests/instacart_alerts_test.yml` – 13 сценариев
  (fire/resolve, staleness-guard, v2-фильтр, operation-фильтр, DQ status=fail /
  warn no-fire, absent DQ, rate heartbeat, потеря наблюдаемости
  up{job=airflow-statsd}=0, оба пути DwhPostgresDown pg_up=0 / up{job=postgres}=0).
- На здоровом стеке все правила inactive (ложных срабатываний нет); на реальном
  провале соответствующий алерт firing и доставляется в Alertmanager.

## Деплой на Algol после merge

Все команды compose на Algol выполнять строго с
`-f /opt/instacart-dwh/project/infrastructure/docker-compose.yaml`:

```bash
cd /opt/instacart-dwh && git pull
# до up -d: проверить /opt/instacart-dwh/project/.env – при желании выставить
# GRAFANA_ADMIN_PASSWORD (дефолт admin) и убедиться, что порты 3000/9090/9093
# свободны (на совмещённом хосте их могут занимать соседние проекты):
docker ps --format '{{.Names}} {{.Ports}}' | grep -E '3000|9090|9093'
docker compose -f /opt/instacart-dwh/project/infrastructure/docker-compose.yaml --profile monitoring up -d
```

Пересоздаст airflow-контейнеры (новые env метрик) и s3minio (public metrics).
Алертинг: поднимется alertmanager (порт 9093), prometheus пересоздастся
с mount правил (`monitoring/prometheus/rules`); Grafana подхватит дашборд
`instacart-alerts` provisioning'ом. `scripts/init.sql` не менялся – применять не нужно.

## Контракты метрик, учтённые в алертинге

Правила `instacart_alerts.yml` опираются на эти контракты:

- `instacart_dbt_last_run_success == 0` зажигается и на **старой** последней
  строке FAILED (например, архивный v1-DAG или давний неудачный прогон) –
  до следующего успешного прогона. Комбинировать со staleness
  (`age_seconds`) и/или фильтром по активным `*_v2` dag_id.
- Отсутствующие метрики нарушений: `sum(...) or vector(0)` / `absent()`.
- `load_last_success{operation="load_reference"}=0` при `skipped` – не авария.
- Синтетические серии UDP-инжекции верификации в коде/дашбордах отсутствуют;
  runtime statsd-exporter очищается рестартом контейнера.
