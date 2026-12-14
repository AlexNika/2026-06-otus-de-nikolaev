# Instacart DWH — dbt-проект

Хранилище данных для набора [Instacart Market Basket Analysis](https://www.instacart.com/datasets/grocery-shopping-2017): ~3.35 млн заказов, ~33.8 млн позиций в корзинах, 206 тыс. пользователей, ~50 тыс. товаров. Целевая БД — PostgreSQL 16 (`dwh-postgres`), dbt-core 1.12 + dbt-postgres 1.11, запуск из Airflow-контейнеров.

## Слои и схемы

| Слой | Схема в БД | Назначение |
|---|---|---|
| staging | `staging` | Тонкие view поверх raw-таблиц: приведение типов, очистка, технические колонки. Не хранить данные, только трансформация. |
| dds | `dds` | Детальный слой (DWH-ядро): факты и измерения, incremental-загрузка побатчево. Единственный источник правды для mart. |
| mart | `mart` | Витрины для BI (DataLens) и аналитики: готовые агрегаты и расширенные факты. |

Данные raw загружаются батчами (`_batch_num` 0–29, батчи разбиты по `user_id % 30` — все заказы пользователя живут в одном батче). Побатчевая incremental-загрузка управляется переменной `batch_num`.

## Как пользоваться

```bash
# из контейнера airflow-worker (или локально при настроенном профиле)
dbt deps                                   # установить пакеты (dbt_utils)
dbt build --select tag:staging             # по слоям: tag:dds, tag:mart
dbt run  --select tag:dds --vars '{"batch_num": 5}'   # побатчевый incremental-прогон
dbt test --select tag:mart
```

**Smoke-first**: правки SQL сначала проверять на мини-фикстуре — `bash scripts/smoke_dbt.sh` из `project/` (БД `instacart_smoke`, ~1 мин: source freshness-гейт / первый прогон / incremental батча 1 / full-refresh mart). Полные прогоны на 33.8M строк — только после smoke.

Правила:

- `batch_num: -1` (по умолчанию) — incremental-модели не обрабатывают ничего (безопасный no-op).
- Полный прогон mart — только с `--full-refresh` (меняются типы отношений, пересоздаются matview).
- **Изменили SQL materialized_view-модели → обязателен `dbt run --full-refresh --select <model>+`**: обычный прогон делает лишь `REFRESH` старого определения (dbt-core #8862), изменение SQL молча не применяется.
- Материализованные представления mart пересчитываются (`REFRESH`) на каждый прогон; уникальные индексы созданы через `indexes`-конфиг и позволяют в будущем делать `REFRESH ... CONCURRENTLY` без блокировок BI.

### Свежесть источников (DQ-гейт)

У `raw.orders` и `raw.order_products` в `models/staging/sources.yml` заданы `loaded_at_field: _load_dt` (выставляется явно в `instacart_batch_load_v2`, naive UTC через `_utcnow()`; `DEFAULT CURRENT_TIMESTAMP` в DDL — только fallback) и пороги: `warn_after` — 24 ч, `error_after` — 48 ч. Справочники статичны (грузятся один раз) — freshness для них намеренно не задан, dbt их пропускает.

```bash
dbt source freshness --select source:raw --vars '{"batch_num": 5}'   # свежесть батча 5
dbt source freshness --select source:raw                            # batch_num=-1 → весь слой
# артефакт результата: target/sources.json
```

Свежесть проверяется **побатчево**: `freshness.filter` ограничивает `max(_load_dt)` срезом `_batch_num = var('batch_num')` (скан по существующим индексам `idx_raw_*_batch`, ~0.2 с вместо полного скана 33.8M строк) — свежезагруженный батч не маскирует протухший. При `batch_num = -1` (ручной прогон без `--vars`) — fallback на весь слой.

В пайплайне свежесть проверяет задача `check_source_freshness` DAG `instacart_transform_v2` **до** `dbt run` staging: `error` (exit 1) блокирует трансформацию и фиксирует `FAILED` в `control.dbt_runs`, `warn` (exit 0) — не блокирует. Селектор переопределяется env-переменной `DBT_FRESHNESS_SELECTOR` (пустое значение нормализуется к дефолту `source:raw` — гейт нельзя молча отключить). Повторный прогон трансформации после простоя >48 ч требует идемпотентной перезагрузки батча через `instacart_batch_load_v2` (или осознанной правки порогов в `sources.yml`).

---

## Слой staging (схема `staging`, все — view)

Технический слой: не предназначен для прямых запросов из BI, используется только моделями dds/mart.

### stg_orders
Заказы из `raw.orders`. Приводит типы, фильтрует `eval_set` до `prior`/`train`, добавляет `src_batch_num`. Ключевая особенность: в исходном датасете нет дат — модель **восстанавливает `order_date`** от «якорной» даты (`var('order_anchor_date')`, по умолчанию 2026-01-15), вычитая кумулятивную сумму `days_since_prior_order` в рамках истории пользователя.
Зерно: один заказ. Колонки: `order_id`, `user_id`, `order_number`, `order_dow` (0=вс…6=сб), `order_hour_of_day`, `days_since_prior_order`, `eval_set`, `src_batch_num`, `order_date`.

### stg_order_products
Позиции корзин из `raw.order_products`. `reordered` приводится к boolean, добавляются `src_source`, `src_batch_num` и суррогатный ключ `order_product_sk = '<order_id>:<product_id>'`.
Зерно: одна позиция товара в заказе.

### stg_products / stg_aisles / stg_departments
Справочники товаров, полок (aisles, 134 шт.) и департаментов (21 шт.): trim/nullif-очистка названий, приведение типов id.
Зерно: один товар / одна полка / один департамент.

---

## Слой dds (схема `dds`)

Ядро хранилища. Факты — incremental (`delete+insert` по `src_batch_num`, unique_key — естественный ключ), измерения — таблицы.

### fct_orders (incremental, key `order_id`)
Факт заказов: один заказ = одна строка. Колонки: `order_id`, `user_id`, `order_date`, `order_dow`, `order_hour_of_day`, `days_since_prior_order`, `order_number`, `src_source` (prior/train), `src_batch_num`.
Использование: база для всех расчётов по заказам (частота, время, динамика); join-ключ к `fct_order_items` — `order_id`.

### fct_order_items (incremental, key `order_product_sk`)
Факт позиций корзины: одна строка = один товар в заказе. Колонки: `order_product_sk`, `order_id`, `product_id`, `add_to_cart_order` (позиция добавления в корзину, 1+), `reordered` (повторная покупка товара), `src_batch_num`, `src_source`.
Использование: анализ состава корзин, реордеров, позиций товаров.

### dim_users (incremental, SCD2)
История пользователей по типу 2 (Slowly Changing Dimension): каждая версия атрибутов — отдельная строка с `valid_from`, `valid_to`, `current_flag`. `user_sk` — суррогатный ключ версии (md5 от user_id + valid_from).
Метрики версии: `first_order_date`, `last_order_date`, `total_orders`, `total_distinct_products`, `total_order_items`.
Использование: для «текущего» среза всегда фильтруйте `current_flag = true` (или берите mart-вью `dim_users_current`); для анализа «как менялся профиль пользователя» — полная история версий.

### dim_products (table)
Товары, обогащённые названиями полок и департаментов: `product_id`, `product_name`, `aisle_id`, `aisle_name`, `department_id`, `department_name`.
Использование: главное измерение для товарной аналитики; join по `product_id`.

### dim_date (table)
Календарь с запасом ±365 дней (`var('dim_date_padding_days')`) вокруг диапазона дат заказов: `date`, `day_of_week`, `month`, `year`, `is_weekend`.
Использование: временные срезы, календарные join; источник distinct-дней недели для `mart.dim_order_time`.

---

## Слой mart (схема `mart`)

Витрины для BI. Три больших факта — incremental-таблицы (быстрый SELECT для дашбордов), кросс-батчевые агрегаты — материализованные представления (пересчёт на каждый прогон), справочники — view.

### Измерения (view)

**dim_aisles** — полки: `aisle_id`, `aisle_name` (134 строки). Срез/фильтр товарной аналитики по полкам.

**dim_departments** — департаменты: `department_id`, `department_name` (21 строка). Верхний уровень товарной иерархии.

**dim_order_time** — время заказа: все комбинации день недели × час (7×24=168 строк) с атрибутами `is_weekend`, `day_part` (morning 5–11 / day 12–17 / evening 18–22 / night 23–4), `hour_label` ('00:00'…'23:00'), `dow_name` (полное название дня недели). Используется как измерение для осей дашбордов суточной/недельной динамики; join по `(dow, hour)`.

**dim_products_current** (в БД — `mart.dim_products`) — витрина товаров dds.dim_products «как есть»: `product_id`, `product_name`, `aisle_id/name`, `department_id/name`. Справочник товаров для BI.

**dim_users_current** (в БД — `mart.dim_users`) — текущий срез SCD2 (`current_flag = true`): одна строка на пользователя с пожизненными метриками `first_order_date`, `last_order_date`, `total_orders`, `total_distinct_products`, `total_order_items`. Использовать для сегментации пользователей (по давности, частоте, объёму покупок).

### Факты (incremental-таблицы, delete+insert по `src_batch_num`)

В `fct_orders_enriched` и `fct_user_order_history` метрики корзины предагрегируются по `order_id` из батч-среза `fct_order_items` (батч-фильтр в `WHERE` агрегации использует `idx_fct_order_items_batch_num`), затем join 1:1 к заказам батча. Прежний предикат `op.src_batch_num` в `ON` левого join batch-индекс не использовал (план шёл по `idx_fct_order_items_order_id` + Filter) и искажал оценку строк в ~10 раз из-за предположения независимости колонок; EXPLAIN ANALYZE батча 0: старая форма 1970 ms, предагрегация 1335 ms (ревью 13.12).

**fct_orders_enriched** — заказы с метриками корзины. Зерно: заказ.
`order_id`, `user_id`, `order_date/dow/hour_of_day`, `order_number`, `days_since_prior_order`, `src_source`, `src_batch_num` + `items_count` (позиций в корзине), `reordered_items_count`, `reorder_rate` (доля повторных покупок в корзине, 0..1), `distinct_products_count`.
Как пользоваться: основная витрина «заказ = строка» для дашбордов по динамике заказов, размеру корзины, доле реордеров; фильтры по `src_source`/датам; join к `dim_users_current` по `user_id`, к `dim_order_time` по `(order_dow, order_hour_of_day)`.

**fct_order_items_enriched** — позиции корзин, расширенные товарными и временными атрибутами. Зерно: позиция товара (~33.8 млн строк).
`order_product_sk`, `order_id`, `user_id`, `product_id`, `aisle_id`, `department_id`, `add_to_cart_order`, `reordered`, `order_date/dow/hour_of_day`, `order_number`, `src_batch_num`.
Как пользоваться: детальная витрина «одна строка = товар в корзине» — любые кастомные срезы (товар × время × пользователь) без join нескольких таблиц. Тяжёлая (несколько ГБ) — осознанный выбор ради скорости BI.

**fct_user_order_history** — хронология заказов пользователя с нарастающими итогами. Зерно: заказ.
Все колонки заказа + `items_count`, `reordered_items_count`, `cumulative_orders` (порядковый номер заказа пользователя = `order_number`), `cumulative_items`, `cumulative_reordered_items`, `running_avg_items_per_order` (скользящий средний размер корзины).
Как пользоваться: RFM-подобный анализ, «путь пользователя» (рост корзины со временем), когортные графики среднего чека. Корректна при побатчевой загрузке, т.к. вся история пользователя попадает в один батч.

**fct_user_segments** — RFM-подобная сегментация клиентов без стоимостных метрик. Зерно: `user_id` (206 тыс. строк). **Incremental** (delete+insert по `src_batch_num`): все заказы и позиции пользователя лежат в одном батче (инвариант `user_id % 30`), кросс-пользовательских метрик нет — полный пересчёт 33.8M строк на каждом батче не нужен (~15 с/батч вместо ~7 мин у materialized_view, ревью 13.12).
Метрики: `recency_days` (от `MAX(order_date)` витрины заказов до последнего заказа пользователя; при согласованных vars равен якорной дате, рассинхрон `order_anchor_date` не даёт отрицательных значений), `total_orders` (Frequency), `total_items` / `avg_basket_size` (Volume), `avg_days_between_orders` (среднее `days_since_prior_order` по заказам 2+; NULL для пользователей с одним заказом), `user_reorder_rate` (пожизненная доля повторных покупок), `favorite_department_id`/`favorite_department` (департамент с наибольшим числом купленных позиций, `DISTINCT ON` вместо WindowAgg), `user_segment`.
Сегменты (пороги — `vars segment_*` в `dbt_project.yml`, калиброваны по распределению датасета):
- `Champions` — `total_orders >= 30` и `user_reorder_rate >= 0.6`;
- `Loyal` — `total_orders >= 10` и `user_reorder_rate >= 0.4`;
- `Regular` — `total_orders >= 4`;
- `Occasional / At Risk` — остальные.
Особенность датасета: последний заказ каждого пользователя приходится на якорную дату, поэтому `recency_days = 0` у всех (аналогично retention ~ 1.0) — сегментация опирается на Frequency и лояльность, а не на Recency.
В витрине сохраняется `src_batch_num` (lineage батча, как у прочих incremental-фактов); батч-сканы опираются на `idx_fct_orders_enriched_batch_num` и `idx_fct_order_items_enriched_batch_num` (post_hook обеих моделей) — без них incremental-батч segments делал полный Seq Scan 419 МБ (повторное ревью 13.12).
Как пользоваться: распределение клиентов по сегментам, сравнение сегментов по размеру корзины и reorder rate, фильтр по любимому департаменту; join к `dim_users_current` по `user_id`.

### Материализованные представления (пересчитываются каждый прогон)

Тяжёлые кросс-батчевые MV (сканы 33.8M строк: cooccurrence, popularity, cart_position, aisle/department/reorder summary) помечены тегом `mv_heavy` и исключены из per-batch селектора marts-DAG (`DBT_MARTS_RUN_SELECTOR='tag:mart --exclude tag:mv_heavy'`): их REFRESH выполняется nightly/full-refresh прогоном (`DBT_MARTS_FULL_REFRESH_SELECTOR='tag:mart'`). Лёгкие MV (сканы 3.3M: hourly, retention, daily KPI) обновляются на каждом батче. Финальный прогон после загрузки всех батчей — обязательно с `full_refresh=true`.

**fct_reorder_summary** — реордеры по товарам. Зерно: товар.
`total_orders_with_product`, `reorder_count`, `reorder_rate`, `rank_by_reorder_rate`, `rank_by_total_orders` + имена товара/полки/департамента.
Как пользоваться: топ самых «повторно покупаемых» товаров (rank_by_reorder_rate = 1 — максимум); ожидается лидерство бананов/ягод/молока.

**fct_product_popularity** — популярность товаров. Зерно: товар.
`times_ordered` (сколько раз товар попадал в корзины), `unique_buyers`, `avg_cart_position` (средняя позиция добавления в корзину, округл. 2), `share_of_orders` (доля всех заказов с товаром, 0..1), `popularity_rank` + `aisle_id`/`department_id` и имена полки/департамента (удобные связи и фильтры в DataLens).
Оптимальность (ревью 13.12): двухэтапная агрегация `(product_id, user_id) -> product_id` по enriched вместо `COUNT(DISTINCT)` с сортировкой 33.8M строк шириной 83 байта; имена присоединяются после агрегации (49k строк). EXPLAIN cost 6.69M → ~2.6M.
Как пользоваться: рейтинг продаж, охват аудитории товаром; `share_of_orders` — для диаграмм вклада.

**fct_cart_position_analysis** — позиции товаров в корзине. Зерно: товар.
`times_ordered`, `unique_buyers`, `avg_cart_position`, `median_cart_position`, `first_position_count/rate` (доля корзин, где товар добавили первым), `reorder_rate` + `aisle_id`/`department_id` и имена полки/департамента.
Оптимальность: агрегация и `PERCENTILE_CONT` по целочисленному `product_id` (узкий Sort), имена и `unique_buyers` — после агрегации.
Как пользоваться: проверка гипотез «товары первой необходимости добавляют в корзину первыми»; связь позиции и реордера.

**fct_hourly_order_patterns** — суточная/недельная активность. Зерно: (день недели, час) — 168 строк.
`orders_count`, `unique_users`, `avg_items_per_order`, `avg_reorder_rate` + `dow_name`, `is_weekend`, `day_part`.
Как пользоваться: тепловые карты и линейные графики «когда заказывают»; сравнение будни/выходные, утро/вечер.

**fct_department_summary** — итоги по департаментам (21 строка): `products_count`, `times_ordered`, `unique_buyers`, `reorder_rate`, `rank_by_orders`. Верхнеуровневая структура продаж.

**fct_aisle_summary** — итоги по полкам внутри департаментов (134 строки): те же метрики + `department_id`/`department_name` (полка принадлежит ровно одному департаменту; имена — после агрегации по целочисленным ключам напрямую из enriched, без join до GROUP BY) и `rank_by_orders_in_dept` (ранг полки в департаменте). Детализация department-витрины.

**fct_product_cooccurrence** — пары товаров, которые покупают вместе, с метриками Association Rules. Зерно: неупорядоченная пара (`product_id_a < product_id_b`), порог поддержки — `var('cooccurrence_min_support')` (по умолчанию 50 совместных заказов), ~600 тыс. пар.
Колонки: id/имена/полки/департаменты обоих товаров, `co_occurrence_count`, `support` (доля корзин с парой, 0..1), `confidence_a_to_b` / `confidence_b_to_a` (условные вероятности «в корзине с A есть B» и наоборот, 0..1, 6 знаков), `lift` (`support / (support_a * support_b)`; > 1 — товары встречаются вместе чаще, чем при независимости), `rank_by_cooccurrence` (tie-breaker по id пары).
Как пользоваться: market-basket analysis — «с этим товаром покупают» (фильтр по `product_id_a`/`product_id_b` или департаменту), рекомендации и планирование выкладки. Сортировка по `co_occurrence_count` даёт популярные пары (бананы), сортировка по `lift` — реальные связки товаров.
Производительность (замеры EXPLAIN на полных данных, ревью 13.12): self-join порождает **~249 млн** промежуточных пар; HashAggregate при `work_mem=64MB` планирует 128 партиций и льёт их во временные файлы. Pre-hook `SET LOCAL work_mem='256MB'` (только транзакция этой модели) снижает партиции до 32; замер REFRESH после рычагов: **16 мин 05 с** против 28 мин 18 с до них (threads=2, gather=2, spill 8.2 GB за прогон). DSM-сегменты parallel-агрегации должны помещаться в `shm_size` контейнера (4gb в compose): при 512MB ловили `ENOSPC resize DSM`. Тег `mv_heavy` выносит модель из per-batch прогона marts-DAG. Префильтр редких товаров квадратичного выигрыша НЕ даёт: 45.2% товаров с cnt<50 дают лишь 1.27% позиций и ~2.5% пар.

**fct_user_retention** — матрица удержания пользователей по месяцам. Зерно: (когорта, смещение в месяцах).
`cohort_month` (месяц первого заказа), `months_since_first`, `active_users`, `orders_count`, `cohort_size`, `retention_rate` (active/cohort, 0..1).
Как пользоваться: классическая retention-таблица/heat-map для DataLens — строки `cohort_month`, колонки `months_since_first`, значение `retention_rate`. Особенность датасета: даты заказов синтетически восстановлены от якорной даты и сжаты во времени, поэтому фактический retention близок к 1.0 — витрина демонстрирует механику когортного анализа, а не реальное затухание.

**fct_daily_orders_kpi** — дневные KPI для Executive Overview. Зерно: `order_date` (366 дней на полном датасете).
Календарные атрибуты `year`, `month`, `week_start` (понедельник недели), `dow`, `is_weekend` берутся из `dds.dim_date` по `order_date` — консистентны с синтетической осью времени (в отличие от `fct_hourly_order_patterns`, где используется сырой `order_dow`).
Метрики: `orders_count`, `active_users`, `new_users` (заказы с `order_number = 1` — плотная нумерация guarded тестом; отдельный JOIN к `dim_users_current` не нужен), `returning_users` (= `active_users - new_users`), `total_items`, `total_reordered_items`, `avg_basket_size`, `avg_reorder_rate`.
`avg_reorder_rate` — НЕвзвешенное среднее долей корзин дня; для взвешенной доли и агрегации по неделям/месяцам в BI используйте `total_reordered_items / total_items` (усреднять `avg_*` по дням некорректно — разное число заказов по дням).
**Артефакт якорной даты**: последний день (`order_anchor_date`, 2026-01-15) содержит ~40x заказов против соседних (209 701 против ~4 800) и 100% базы активных пользователей — ожидаемый пик на графиках Executive Overview, не аномалия данных.
Как пользоваться: KPI-карточки и динамика заказов/корзины по дням и неделям в DataLens; фильтры «будни vs выходные» (`is_weekend`), агрегация по `week_start`/`month`.

### Сингулярные тесты: бизнес-правила и reconciliation (DQ)

Кросс-слойные тесты (ссылающиеся на несколько слоёв) обязательно помечаются тегом `mart` и исключаются из селекторов transform/dds DAG-ов (`--exclude tag:mart`) — иначе они подтягиваются косвенной селекцией до сборки dds/mart. Тесты только на raw-источниках (`tests/raw/`) подхватываются селектором `source:*` DAG-а `instacart_transform_v2`.

**`tests/raw/` — бизнес-правила сырого слоя (TODO 2.3):**

- `assert_orders_days_since_prior_valid` — `days_since_prior_order` строго `NULL` для первого заказа пользователя (`order_number = 1`) и `NOT NULL` в диапазоне `0..30` для последующих (Instacart ограничивает интервал 30 днями); битый `order_number` (`NULL` или `< 1`) — тоже нарушение (в raw для `order_number` нет not_null/range-тестов).
- `assert_no_empty_orders` — каждый заказ `raw.orders` имеет хотя бы одну строку в `raw.order_products` («пустых» заказов нет; `eval_set='test'` отфильтрован ещё в `data_preparation.py` именно из-за отсутствия `order_products`). При `batch_num >= 0` фильтруются только заказы батча, позиции намеренно без фильтра — заказ с позициями в чужом батче будет пойман (скан по батч-индексам вместо полного anti-join 3.35M × 33.8M на каждом батче).

**`tests/mart/` — инварианты и reconciliation:**

- `assert_one_batch_per_user` — все заказы пользователя в одном батче (условие корректности incremental-стратегии mart).
- `assert_dense_order_number_per_user` — нумерация заказов пользователя плотная, с 1 (валидирует `cumulative_orders = order_number`).
- `assert_fct_orders_enriched_matches_dds` — mart-факт заказов не теряет/не дублирует строки относительно dds.
- `assert_fct_daily_orders_kpi_matches_enriched` — сумма `orders_count`/`total_items` дневных KPI сходится с `fct_orders_enriched`.
- `assert_fct_user_segments_matches_users` — сегментация покрывает ровно текущий срез SCD2, `total_orders` совпадает с измерением.
- `assert_row_counts_reconciliation` — число строк сходится по цепочкам `raw → staging → dds → mart` отдельно для заказов (`orders → stg_orders → fct_orders → fct_orders_enriched`) и позиций (`order_products → stg_order_products → fct_order_items → fct_order_items_enriched`); `raw_rows = 0` — fail-closed на пустых данных. При `batch_num >= 0` сверка побатчевая (сканы по батч-индексам; `stg_orders` ожидаемо сканирует raw целиком — фильтр не проталкивается сквозь оконную функцию), `batch_num = -1` — целые слои.
- `assert_global_reorder_rate_valid` — глобальный взвешенный `reorder_rate` по всем корзинам в `0..1` + cross-check агрегатов `fct_order_items_enriched` и `fct_orders_enriched` (позиции и заказы не могут расходиться).
- `assert_user_retention_cohorts_valid` — `cohort_size > 0`, `active_users <= cohort_size`, `orders_count >= active_users` (счётчики до округления `retention_rate`).
- `assert_cooccurrence_lift_consistent` (тег `mv_heavy` — только full-refresh/nightly) — тождество Association Rules `lift = confidence_a_to_b * confidence_b_to_a / support` в замкнутой форме `|lift·s − ca·cb| ≤ δ·s + ε·(lift+ca+cb) + 3δε + 3ε²` (ε = 5e-7, δ = 5e-5 — ошибки округления; без деления на малый support, строгая граница для любых s > 0; NULL-колонки не проходят молча). Диапазоны `lift > 0`, `support/confidence 0..1` уже проверяются generic-тестами. Проверено на полной БД: 600 388 пар, violations = 0.

---

## Персистенция результатов DQ (`control.dq_test_results`)

История результатов каждого dbt-теста каждого прогона (TODO 2.4) — для Grafana и технического экрана DataLens:

- **Таблица `control.dq_test_results`** (`scripts/init.sql`): `dag_id`, `run_id`, `batch_num`, `layer` (`raw`/`staging`/`dds`/`mart`), `test_name`, `model_name` (привязанная модель/источник; `NULL` у кросс-слойных тестов), `status` (`pass`/`fail`/`warn`/`error`/`skipped`), `failures` (число проваленных строк), `execution_time_sec`, `checked_at`.
- **Механизм**: `_shared/dq.py` парсит `run_results.json` (+ `manifest.json` для имён/тегов/привязки) сразу после завершения `dbt test` в `run_dbt` — **до** проверки returncode, поэтому провалы тестов (exit 1) тоже попадают в историю. Слой классифицируется по тегам теста → слою единственного родителя → дефолту DAG-а; `model_name` у generic source-тестов (включая relationships с двумя родителями) извлекается из `test_metadata.kwargs.model`. Персистенция покрывает только `dbt test`/`build`: `dbt source freshness` — отдельный DQ-гейт (артефакт `sources.json`, статус в `control.dbt_runs`), в `control.dq_test_results` он не пишется.
- **Артефакты на DAG**: каждый transform-DAG запускает dbt с `--target-path target/<dag_id>` — параллельные ручные прогоны разных DAG-ов не перетирают `run_results.json`/`manifest.json` друг друга; постоянный путь на DAG сохраняет partial parsing между его запусками.
- **Защита от устаревшего артефакта**: если dbt упал до записи результатов, предыдущий `run_results.json` не персистится — свежесть определяется по `metadata.generated_at` (часы dbt-процесса, без усечения mtime на bind-mount/WSL2), fallback — mtime с допуском 1 с. Строки предыдущей успешной попытки при таком падении ретрая сохраняются в истории (диагностика не теряется).
- **Идемпотентность**: `DELETE` по `(dag_id, run_id)` + `INSERT` в одной транзакции — ретрай задачи Airflow не плодит дубликаты.
- **Best-effort**: ошибка персистенции логируется, но не маскирует результат dbt (гейт качества — returncode `dbt test`, а не запись истории).
- **Селекторы**: все `DBT_*_SELECTOR` нормализуются (`selector_from_env`: пустое `KEY=` из `.env` → дефолт кода) и защищены `require_selector=True` — пустой `.env` не может молча отключить прогон/тесты/DQ-гейт.
- **Витрины** (`scripts/init.sql`):
  - `control.v_dq_summary` — pass rate по слоям и история прогонов (зерно: прогон DAG × слой): `tests_total/passed/failed/warned/error/skipped`, `pass_rate`, `first/last_checked_at`;
  - `control.v_dq_latest_failures` — `fail`/`warn`/`error`-строки самого свежего прогона каждого DAG (последние ошибки).

Smoke-контур (`scripts/smoke_dbt.sh`) проверяет оба пути: позитивный (все тесты `pass`, `pass_rate = 1` в `v_dq_summary`) и негативный (нарушение бизнес-правила `days_since_prior_order` ловится тестом и персистится со `status = 'fail'`, попадая в `v_dq_latest_failures`).
