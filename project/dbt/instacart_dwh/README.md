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

Правила:

- `batch_num: -1` (по умолчанию) — incremental-модели не обрабатывают ничего (безопасный no-op).
- Полный прогон mart — только с `--full-refresh` (меняются типы отношений, пересоздаются matview).
- **Изменили SQL materialized_view-модели → обязателен `dbt run --full-refresh --select <model>+`**: обычный прогон делает лишь `REFRESH` старого определения (dbt-core #8862), изменение SQL молча не применяется.
- Материализованные представления mart пересчитываются (`REFRESH`) на каждый прогон; уникальные индексы созданы через `indexes`-конфиг и позволяют в будущем делать `REFRESH ... CONCURRENTLY` без блокировок BI.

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

**fct_orders_enriched** — заказы с метриками корзины. Зерно: заказ.
`order_id`, `user_id`, `order_date/dow/hour_of_day`, `order_number`, `days_since_prior_order`, `src_source`, `src_batch_num` + `items_count` (позиций в корзине), `reordered_items_count`, `reorder_rate` (доля повторных покупок в корзине, 0..1), `distinct_products_count`.
Как пользоваться: основная витрина «заказ = строка» для дашбордов по динамике заказов, размеру корзины, доле реордеров; фильтры по `src_source`/датам; join к `dim_users_current` по `user_id`, к `dim_order_time` по `(order_dow, order_hour_of_day)`.

**fct_order_items_enriched** — позиции корзин, расширенные товарными и временными атрибутами. Зерно: позиция товара (~33.8 млн строк).
`order_product_sk`, `order_id`, `user_id`, `product_id`, `aisle_id`, `department_id`, `add_to_cart_order`, `reordered`, `order_date/dow/hour_of_day`, `order_number`, `src_batch_num`.
Как пользоваться: детальная витрина «одна строка = товар в корзине» — любые кастомные срезы (товар × время × пользователь) без join нескольких таблиц. Тяжёлая (несколько ГБ) — осознанный выбор ради скорости BI.

**fct_user_order_history** — хронология заказов пользователя с нарастающими итогами. Зерно: заказ.
Все колонки заказа + `items_count`, `reordered_items_count`, `cumulative_orders` (порядковый номер заказа пользователя = `order_number`), `cumulative_items`, `cumulative_reordered_items`, `running_avg_items_per_order` (скользящий средний размер корзины).
Как пользоваться: RFM-подобный анализ, «путь пользователя» (рост корзины со временем), когортные графики среднего чека. Корректна при побатчевой загрузке, т.к. вся история пользователя попадает в один батч.

### Материализованные представления (пересчитываются каждый прогон)

**fct_reorder_summary** — реордеры по товарам. Зерно: товар.
`total_orders_with_product`, `reorder_count`, `reorder_rate`, `rank_by_reorder_rate`, `rank_by_total_orders` + имена товара/полки/департамента.
Как пользоваться: топ самых «повторно покупаемых» товаров (rank_by_reorder_rate = 1 — максимум); ожидается лидерство бананов/ягод/молока.

**fct_product_popularity** — популярность товаров. Зерно: товар.
`times_ordered` (сколько раз товар попадал в корзины), `unique_buyers`, `avg_cart_position` (средняя позиция добавления в корзину, округл. 2), `share_of_orders` (доля всех заказов с товаром, 0..1), `popularity_rank`.
Как пользоваться: рейтинг продаж, охват аудитории товаром; `share_of_orders` — для диаграмм вклада.

**fct_cart_position_analysis** — позиции товаров в корзине. Зерно: товар.
`times_ordered`, `unique_buyers`, `avg_cart_position`, `median_cart_position`, `first_position_count/rate` (доля корзин, где товар добавили первым), `reorder_rate`.
Как пользоваться: проверка гипотез «товары первой необходимости добавляют в корзину первыми»; связь позиции и реордера.

**fct_hourly_order_patterns** — суточная/недельная активность. Зерно: (день недели, час) — 168 строк.
`orders_count`, `unique_users`, `avg_items_per_order`, `avg_reorder_rate` + `dow_name`, `is_weekend`, `day_part`.
Как пользоваться: тепловые карты и линейные графики «когда заказывают»; сравнение будни/выходные, утро/вечер.

**fct_department_summary** — итоги по департаментам (21 строка): `products_count`, `times_ordered`, `unique_buyers`, `reorder_rate`, `rank_by_orders`. Верхнеуровневая структура продаж.

**fct_aisle_summary** — итоги по полкам внутри департаментов (134 строки): те же метрики + `rank_by_orders_in_dept` (ранг полки в департаменте). Детализация department-витрины.

**fct_product_cooccurrence** — пары товаров, которые покупают вместе. Зерно: неупорядоченная пара (`product_id_a < product_id_b`), порог поддержки — `var('cooccurrence_min_support')` (по умолчанию 50 совместных заказов), ~600 тыс. пар.
Колонки: id/имена/департаменты обоих товаров, `co_occurrence_count`, `rank_by_cooccurrence`.
Как пользоваться: market-basket analysis — «с этим товаром покупают» (фильтр по `product_id_a` или `product_id_b` + сортировка по `co_occurrence_count`), рекомендации, планирование выкладки. Пересчёт ~2.5 мин — приемлем для ночного REFRESH.

**fct_user_retention** — матрица удержания пользователей по месяцам. Зерно: (когорта, смещение в месяцах).
`cohort_month` (месяц первого заказа), `months_since_first`, `active_users`, `orders_count`, `cohort_size`, `retention_rate` (active/cohort, 0..1).
Как пользоваться: классическая retention-таблица/heat-map для DataLens — строки `cohort_month`, колонки `months_since_first`, значение `retention_rate`. Особенность датасета: даты заказов синтетически восстановлены от якорной даты и сжаты во времени, поэтому фактический retention близок к 1.0 — витрина демонстрирует механику когортного анализа, а не реальное затухание.

### Сингулярные тесты (`tests/mart/`)

- `assert_one_batch_per_user` — все заказы пользователя в одном батче (условие корректности incremental-стратегии mart).
- `assert_dense_order_number_per_user` — нумерация заказов пользователя плотная, с 1 (валидирует `cumulative_orders = order_number`).
- `assert_fct_orders_enriched_matches_dds` — mart-факт заказов не теряет/не дублирует строки относительно dds.
