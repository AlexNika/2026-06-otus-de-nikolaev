# Эталонные карточки данных (Data Cards / Data Contracts)

> Контракты качества данных DWH Instacart: сущности, гранулярность, допустимые
> диапазоны, ожидания по пропускам, SLA свежести и владельцы.
> Числовые характеристики зафиксированы по **финальному полному прогону** 16.12.2026
> (30 батчей, 3.35M заказов / 33.82M позиций) на PostgreSQL 16: 7035 DQ-проверок,
> 100% pass; замеры времени и объёмов – [architecture.md](architecture.md) §9.
>
> Связанные артефакты:
> - HTML-профили `ydata-profiling`: [`docs/data_profiles/`](data_profiles/README.md) (генерация – `data/profile_data.py`);
> - dbt-тесты и DQ-история: `dbt/instacart_dwh/models/*/schema.yml`, `tests/{raw,dds,mart}/`, `control.dq_test_results` / `control.v_dq_summary`;
> - SCD2-демо: [`docs/scd2_demo.md`](scd2_demo.md);
> - архитектура: [`docs/architecture.md`](architecture.md); бизнес-контекст и стейкхолдеры: [`docs/business_requirements.md`](business_requirements.md).

**Владелец данных (Data Owner / Steward)**: автор проекта, Data Engineer (Alexander Nikolaev) – учебный проект OTUS DE-2026-06.
**Бизнес-потребители витрин `mart.*`**: операционный директор/логистика, категорийный менеджер, маркетолог/CRM, продуктовый аналитик (маппинг «вопрос → витрина → дашборд» – в `docs/business_requirements.md`).

---

## 1. Общие контракты (действуют для всех сущностей)

| Контракт | Значение |
|---|---|
| Источник | Kaggle *Instacart Market Basket Analysis*; `eval_set = 'test'` отфильтрован в `data/data_preparation.py` (нет состава корзины) |
| Партиционирование | `batch_num = user_id % 30` (`batch_00`..`batch_29`); **все заказы одного пользователя – строго в одном батче** (инвариант SCD2 и оконных функций) |
| Lineage-колонки raw | `_batch_num` (номер батча), `_file_name` (имя CSV-источника), `_load_dt` (naive UTC, выставляется в `instacart_batch_load_v2`); в `order_products` дополнительно `_source` (`prior`/`train`) |
| Синтетические даты | `staging.stg_orders.order_date` = якорь `order_anchor_date` (`2026-01-15`) минус кумулятивная сумма `days_since_prior_order`; диапазон заказов `2025-01-15..2026-01-15`. Следствие: `retention_rate ≈ 1.0`, `recency_days = 0` – документированные артефакты, не дефекты |
| SLA свежести (raw.orders, raw.order_products) | `dbt source freshness` по `_load_dt` **побатчево**: `warn_after 24 ч`, `error_after 48 ч` (`models/staging/sources.yml`); error блокирует staging-трансформацию (DQ-гейт `check_source_freshness`) |
| SLA свежести (справочники) | Не задан намеренно: статичны, грузятся один раз (идемпотентный skip) |
| Идемпотентность загрузки | Батч: `DELETE WHERE _batch_num = N` + `COPY` + `raw.load_log` в одной транзакции; источник правды о загрузках – `raw.load_log` |
| Reconciliation | `tests/mart/assert_row_counts_reconciliation`: число строк не теряется и не дублируется по цепочкам `raw → staging → dds → mart` (orders и order_products независимо) |

---

## 2. Карточки слоя `raw`

### 2.1. `raw.orders` – заказы

| | |
|---|---|
| **Назначение** | Сырые заказы пользователей (без `test`); источник фактов заказов и дат |
| **Гранулярность** | 1 строка = 1 заказ (`order_id`) |
| **Объём (полные данные)** | **3 346 083** заказа, **206 209** пользователей (в среднем 16.2 заказа/пользователя); батч 00 – 112 180 заказов |
| **Первичный ключ** | `order_id` (not_null + unique) |
| **Свежесть** | warn 24 ч / error 48 ч по `_load_dt`, побатчево |
| **Профиль** | [batch_00_orders.html](data_profiles/batch_00_orders.html) (батч 00 целиком, minimal) |

| Колонка | Тип | Допустимые значения / диапазон | Пропуски (ожидание) |
|---|---|---|---|
| `order_id` | BIGINT | PK, > 0 | 0 NULL |
| `user_id` | BIGINT | FK-логика на `dds.dim_users`; `user_id % 30 = _batch_num` | 0 NULL |
| `eval_set` | VARCHAR | `prior` \| `train` (accepted_values) | 0 NULL |
| `order_number` | INTEGER | **1..100**, плотная последовательность per user (`assert_dense_order_number_per_user`) | 0 NULL |
| `order_dow` | INTEGER | **0..6** (день недели) | 0 NULL |
| `order_hour_of_day` | INTEGER | **0..23** | 0 NULL |
| `days_since_prior_order` | INTEGER | **0..30**; NULL **строго при `order_number = 1`** | **206 209 NULL (6.16%)** – ровно первые заказы пользователей (`assert_orders_days_since_prior_valid`) |
| `_batch_num` / `_file_name` / `_load_dt` | – | lineage, см. §1 | 0 NULL |

**Бизнес-правила**: заказ не может быть «пустым» – каждый `order_id` имеет ≥ 1 позицию в `raw.order_products` (`tests/raw/assert_no_empty_orders`).

### 2.2. `raw.order_products` – позиции корзин

| | |
|---|---|
| **Назначение** | Состав корзин (`prior` + `train` объединены, происхождение – в `_source`) |
| **Гранулярность** | 1 строка = 1 позиция заказа; пара `(order_id, product_id)` уникальна (инвариант источника: товар встречается в заказе один раз) |
| **Объём** | **33 819 106** позиций; батч 00 – 1 140 194; **49 685** уникальных товаров куплено (3 из 49 688 справочника никогда не покупались) |
| **Связи** | `order_id` → `raw.orders`; `product_id` → `raw.products` |
| **Свежесть** | warn 24 ч / error 48 ч по `_load_dt`, побатчево (батч грузится атомарно с orders) |
| **Профиль** | [batch_00_order_products.html](data_profiles/batch_00_order_products.html) (сэмпл 200 000 из 1 140 194, seed 0.42, minimal) |

| Колонка | Тип | Допустимые значения / диапазон | Пропуски (ожидание) |
|---|---|---|---|
| `order_id` | BIGINT | FK → `raw.orders` | 0 NULL |
| `product_id` | BIGINT | FK → `raw.products` | 0 NULL |
| `add_to_cart_order` | INTEGER | **1..145** (порядок добавления в корзину) | 0 NULL |
| `reordered` | INTEGER | **0 \| 1** (accepted_values); глобальный reorder rate = **0.5901** | 0 NULL |
| `_source` | VARCHAR | `prior` \| `train` (accepted_values, lineage) | 0 NULL |
| `_batch_num` / `_file_name` / `_load_dt` | – | lineage; `_batch_num` позиции = батчу её заказа | 0 NULL |

### 2.3. `raw.products` – справочник товаров

| | |
|---|---|
| **Гранулярность** | 1 строка = 1 товар (`product_id`, PK) |
| **Объём** | **49 688** товаров |
| **Свежесть** | Статичный справочник (без SLA) |
| **Профиль** | [products.html](data_profiles/products.html) (полный профиль) |

| Колонка | Тип | Допустимые значения | Пропуски |
|---|---|---|---|
| `product_id` | BIGINT | PK (unique + not_null) | 0 NULL |
| `product_name` | VARCHAR(255) | Непустое наименование; уникально per row (49 688 / 49 688 без дублей) | 0 NULL |
| `aisle_id` | INTEGER | FK → `raw.aisles` (relationships), **1..134** | 0 NULL |
| `department_id` | INTEGER | FK → `raw.departments` (relationships), **1..21** | 0 NULL |

### 2.4. `raw.aisles` – справочник полок

- **Гранулярность**: 1 строка = 1 полка (`aisle_id`, PK); **134** строки.
- `aisle` VARCHAR(255) – наименование полки, 0 NULL. Статичный справочник.
- **Профиль**: [aisles.html](data_profiles/aisles.html) (полный).

### 2.5. `raw.departments` – справочник департаментов

- **Гранулярность**: 1 строка = 1 департамент (`department_id`, PK); **21** строка.
- `department` VARCHAR(255) – наименование, 0 NULL. Статичный справочник.
- **Профиль**: [departments.html](data_profiles/departments.html) (полный).

---

## 3. Слой `staging` (5 views – очистка и типизация, без агрегаций)

| Модель | Гранулярность | Контракт |
|---|---|---|
| `stg_orders` | заказ | Фильтр `eval_set in (prior, train)`, приведение типов, **синтез `order_date`** от якоря (см. §1); `src_batch_num` = `_batch_num` |
| `stg_order_products` | позиция заказа | Приведение типов, lineage `_source`/`src_batch_num` |
| `stg_products` / `stg_aisles` / `stg_departments` | товар / полка / департамент | Приведение типов справочников, 1:1 к raw |

Объёмы 1:1 к raw (reconciliation-тест). Пропуски: только `days_since_prior_order` (6.16%, первые заказы).

---

## 4. Слой `dds` (Star Schema)

### 4.1. `dds.dim_users` – измерение пользователей, **SCD Type 2**

| | |
|---|---|
| **Гранулярность** | 1 строка = 1 **версия** пользователя (`user_sk = md5(user_id \| valid_from)`) |
| **Объём (полные данные)** | **206 209** строк = ровно 1 текущая версия на пользователя, **0 закрытых** – следствие инварианта `user_id % 30` (см. [`docs/scd2_demo.md`](scd2_demo.md): управляемое демо закрытия версии) |
| **Материализация** | incremental `delete+insert` по `user_sk`; `--full-refresh` пересоздаёт историю (1 версия на пользователя) |
| **Инварианты (dbt-тесты)** | Ровно одна `current_flag = true` на `user_id`; у текущей `valid_to IS NULL`; у закрытой `valid_to NOT NULL`; интервалы `[valid_from, valid_to)` не пересекаются; `valid_from <= valid_to`; агрегаты ≥ 0 |

| Колонка | Тип | Контракт |
|---|---|---|
| `user_sk` | TEXT | PK версии (unique + not_null), детерминированный md5 |
| `user_id` | BIGINT | Бизнес-ключ, not_null |
| `valid_from` | DATE | Начало версии: для первой = `first_order_date`; для новой = `last_order_date` пользователя (границы **по датам заказов**, не по времени загрузки); диапазон полных данных `2025-01-15..2026-01-15` |
| `valid_to` | DATE | Эксклюзивная граница = `valid_from` следующей версии; NULL у текущей |
| `current_flag` | BOOLEAN | true ровно у одной версии пользователя |
| `first_order_date` / `last_order_date` | DATE | Агрегаты по **всей** истории пользователя (все батчи), not_null |
| `total_orders` | INTEGER | **3..100** на полных данных, not_null, ≥ 0 |
| `total_distinct_products` / `total_order_items` | INTEGER | ≥ 0, not_null |
| `src_batch_num` | INTEGER | Lineage (max по заказам), **не участвует** в детекции изменений SCD2 |

**Детекция изменений**: `IS DISTINCT FROM` по `first_order_date`, `last_order_date`, `total_orders`, `total_distinct_products`, `total_order_items`. Повторный прогон без изменений – no-op (идемпотентность).

### 4.2. Остальные модели dds

| Модель | Гранулярность | Объём | Контракт |
|---|---|---|---|
| `dds.dim_products` | товар | 49 688 | PK `product_id`; денормализованные `aisle_name`/`department_name` (not_null); FK-целостность к справочникам |
| `dds.dim_date` | календарный день | 1 096 (`2024-01-16..2027-01-15`) | PK `date`; диапазон = размах `order_date` ± `dim_date_padding_days` (365); `dow 0..6`, `month 1..12`, `is_weekend` boolean |
| `dds.fct_orders` | заказ | 3 346 083 | PK `order_id`; FK `user_id` → `dim_users`, `order_date` → `dim_date`; `dow 0..6`, `hour 0..23` |
| `dds.fct_order_items` | позиция заказа | 33 819 106 | FK `order_id` → `fct_orders`, `product_id` → `dim_products`; `reordered` boolean |

---

## 5. Слой `mart` (витрины)

### 5.1. `mart.fct_orders_enriched` – обогащённые заказы

- **Гранулярность**: заказ (`order_id`, PK); incremental `delete+insert` по батчу.
- **Объём**: 3 346 083 (1:1 к `dds.fct_orders`, reconciliation + `assert_fct_orders_enriched_matches_dds`).
- **Ключевые метрики**: `items_count` **1..145** (≥ 1 – пустых заказов нет); `reorder_rate` **0..1** per order; средний размер корзины **10.11**; `reordered_items_count` согласован с `items_count × reorder_rate` (допуск округления: rate округлён до 4 знаков). `total_reordered_items` – колонка `fct_daily_orders_kpi`, не enriched.
- **Профиль**: [mart_fct_orders_enriched.html](data_profiles/mart_fct_orders_enriched.html) (сэмпл 200 000, seed 0.42, minimal).

### 5.2. `mart.fct_user_segments` – поведенческая сегментация (RFM без стоимости)

- **Гранулярность**: пользователь (`user_id`, PK); incremental по батчу.
- **Объём**: 206 209 (1:1 к текущим версиям `dds.dim_users`, `assert_fct_user_segments_matches_users`).
- **Сегменты (полные данные, пороги – `vars segment_*`)**:

| Сегмент | Пользователей | Доля |
|---|---|---|
| Champions | 23 669 | 11.5% |
| Loyal | 65 313 | 31.7% |
| Regular | 108 541 | 52.6% |
| Occasional / At Risk | 8 686 | 4.2% |

- **Особенности**: `recency_days = 0` у всех (артефакт якорных дат, см. §1); `avg_days_between_orders` NULL у пользователей с 1 заказом (контракт модели; на полных данных min `total_orders` = 3, фактических NULL = 0 – сценарий покрыт smoke-фикстурой); `favorite_department(_id)` not_null (INNER JOIN под контракт – пустых корзин нет).
- **Профиль**: [mart_fct_user_segments.html](data_profiles/mart_fct_user_segments.html) (сэмпл 200 000, seed 0.42, minimal).

### 5.3. Остальные витрины (кратко; подробно – `dbt/instacart_dwh/README.md`)

| Витрина | Тип | Гранулярность | Ключевые контракты |
|---|---|---|---|
| `dim_users` (`dim_users_current`) | view | пользователь | Только `current_flag = true` из dds – BI не видит историю SCD2 |
| `dim_products` (`dim_products_current`) | view | товар | Актуальный справочник |
| `dim_aisles` / `dim_departments` | view | полка / департамент | 134 / 21 |
| `dim_order_time` | view | `dow × hour` | 168 строк, unique комбинация, `is_weekend` boolean |
| `fct_order_items_enriched` | incremental | позиция заказа | 1:1 к `dds.fct_order_items` |
| `fct_user_order_history` | incremental | заказ (оконные по `user_id`) | Плотный `order_number`, корректен только при инварианте одного батча на пользователя |
| `fct_daily_orders_kpi` | MV | день | Сверка с enriched (`assert_fct_daily_orders_kpi_matches_enriched`) |
| `fct_hourly_order_patterns` | MV | `dow × hour` | unique комбинация |
| `fct_user_retention` | MV | когорта × месяц | `cohort_size > 0`, `active_users <= cohort_size`; retention ≈ 1.0 – артефакт дат (§1) |
| `fct_department_summary` / `fct_aisle_summary` | MV (`mv_heavy`) | департамент / полка | aisle_summary: предагрегация по целочисленным ключам до join имён; department_summary: GROUP BY после JOIN `dim_products` (с именем); `department_id` в aisle_summary |
| `fct_product_popularity` / `fct_reorder_summary` | MV (`mv_heavy`) | товар | `aisle_id`/`department_id` для связей BI |
| `fct_cart_position_analysis` | MV (`mv_heavy`) | товар | Позиции 1..145, `first_position_rate` 0..1 |
| `fct_product_cooccurrence` | MV (`mv_heavy`) | пара товаров A<B | `support/confidence/lift`; тождество lift проверяется в замкнутой форме (`assert_cooccurrence_lift_consistent`); порог `cooccurrence_min_support` (50) |

**SLA обновления витрин**: per-batch после каждого загруженного батча (кроме `tag:mv_heavy`); тяжёлые MV – nightly/финальный `full_refresh` (`DBT_MARTS_FULL_REFRESH_SELECTOR='tag:mart'`). После изменения SQL любой MV обязателен `--full-refresh` (dbt-core #8862).

---

## 6. Сводка ожиданий по пропускам и аномалиям

| Ожидание | Значение на полных данных | Чем проверяется |
|---|---|---|
| NULL `days_since_prior_order` | **6.16% (206 209)** – строго первые заказы (`order_number = 1`) | `assert_orders_days_since_prior_valid` |
| NULL во всех остальных колонках raw/staging/dds | **0** | not_null-тесты + профили |
| «Пустые» заказы | **0** | `assert_no_empty_orders` |
| Потери/дубли строк raw→staging→dds→mart | **0** | `assert_row_counts_reconciliation` |
| Закрытые версии SCD2 в рабочем прогоне | **0** (по построению инварианта) | `assert_dim_users_one_current_flag_per_user` + демо |
| Товары справочника без покупок | 3 из 49 688 (легитимно) | профиль products.html |
| Глобальный reorder rate | 0.5901 (взвешенный 0..1) | `assert_global_reorder_rate_valid` |

## 7. Регенерация профилей и актуализация карточек

```bash
# из project/, стек поднят, данные загружены (окружение .venv-profiling, Python 3.10–3.13):
.venv-profiling/Scripts/python.exe -m data.profile_data                 # все 7 отчётов
.venv-profiling/Scripts/python.exe -m data.profile_data --groups batch --batch-num 5
```

- Отчёты сохраняются в `docs/data_profiles/` (контроль размера: предупреждение при > 5 MB на файл; текущие 0.5–1.0 MB).
- Сводка прогонов – `docs/data_profiles/summary.json` + `README.md` (строки, режим, сэмпл, размер, дата).
- При изменении контрактов (диапазоны, NULL-ожидания, SLA) обновлять этот документ **вместе** с dbt-тестами: карточка – человекочитаемое отражение `schema.yml` / `tests/`, а не независимый источник правды.
- Пороги свежести фиксированы в `models/staging/sources.yml` (dbt 1.12 не принимает Jinja/env_var в `count`).
