# DataLens: подключение к DWH, датасеты и дашборды

BI-слой проекта: open-source DataLens поверх витрин `mart.*` DWH Instacart.
Подключение и 9 датасетов – §2–4; многовкладочный дашборд «Instacart DWH –
Аналитика» (4 вкладки по бизнес-сценариям) – §8; артефакты BI для
репозитория (экспорт workbook, скриншоты) – §9.

## 1. Стек и выбор версии

Стек – vendored open-source compose (`infrastructure/docker-compose-datalens.yaml`,
9 контейнеров под профилем `datalens`), релиз **v2.9.0** (ui 0.3831.0,
control-api/data-api 0.2457.0, us 1.39.0, auth 0.27.0, meta-manager 0.52.0,
temporal 1.27.2, postgres 16-1.3.0).

**Решение 14.12.2026 (владелец): остаёмся на v2.9.0.** Версия «26.10.0» из
changelog datalens.ru – коммерческий Yandex DataLens On-Premises (другой
дистрибутив: годовая нумерация, лицензия, приватный registry образов).
Последний open-source релиз `datalens-tech/datalens` – v2.9.0 (18.02.2026),
`versions-config.json` в main совпадает с vendored-образами; апгрейд внутри
open-source невозможен (main == v2.9.0). Документированный Public API 26.10.0
относится к коммерческой версии; в open-source есть experimental public API
(`/api/v1`, тот же слой gateway), не включённый по умолчанию.

Запуск (из `project/infrastructure/`):

```bash
docker compose --profile datalens up -d
```

UI: <http://localhost:8088> (`UI_PORT` в `.env`), вход `admin` /
`AUTH_ADMIN_PASSWORD`. Полный стек (DWH + Airflow + MinIO + monitoring +
DataLens, 24 контейнера) помещается в WSL2 16 GB: замерено **11.3/15.5 GiB**,
все контейнеры healthy – останавливать airflow/monitoring не обязательно
(допустимо при нехватке RAM, но не требуется).

**Особенность первого старта**: `datalens-temporal` может выйти с `exited (1)`
(«postgres server is not available»), если `datalens-postgres` ещё инициализирует
demo-данные. Лечение: `docker start datalens-temporal`, дождаться `healthy`,
повторить `docker compose --profile datalens up -d`.

## 2. Подключение к DWH (read-only)

Connection **«Instacart DWH (mart)»** (workbook «Instacart DWH»):
host `dwh-postgres`, port `5432`, database `instacart`, user **`datalens_ro`**.

Роль создаётся в `scripts/init.sql` (идемпотентный DO-блок, демо-пароль
`datalens_ro_secret`, ротация – `ALTER ROLE datalens_ro PASSWORD '...'`):

- `USAGE` + `SELECT` на все таблицы/MV схемы `mart` (18/18 витрин);
- `ALTER DEFAULT PRIVILEGES FOR ROLE instacart IN SCHEMA mart` – будущие
  объекты dbt (в т.ч. после full-refresh с rename-танцем `__dbt_backup`)
  получают `SELECT` автоматически; `FOR ROLE instacart` привязывает правило
  к владельцу объектов dbt (= `INSTACART_DATASOURCE_USERNAME`), а не к
  `CURRENT_USER` запуска init.sql;
- `USAGE` на `control` + `SELECT` только на `control.v_dq_summary` и
  `control.v_dq_latest_failures` (агрегированная история DQ для технического
  экрана; сама `control.dq_test_results` недоступна);
- **нет** доступа к `raw`/`staging`/`dds` и никаких прав на запись – проверено
  негативными тестами (`permission denied for schema raw`, `CREATE TABLE`
  запрещён).

`Check connection` (`verifyConnectionParams`) – HTTP 200. Raw SQL level: `off`
(датасеты только из таблиц, субзапросы не используются).

**Видимость метаданных (не утечка данных)**: `getSources` под `datalens_ro`
показывает имена таблиц всех схем (40 объектов, включая `raw.*`/`dds.*`) –
DataLens интроспектит `pg_catalog`, который читается любым пользователем.
Попытка читать данные из чужих схем даёт `permission denied` (проверено).
На демонстрации dropdown источников шире, чем реальные права на данные.

## 3. Датасеты: 1 датасет = 1 дерево (9 шт.)

**Модель DataLens v2.9.0 однокорневая** (`get_root_avatar_strict()` в
`dl_core/components/dependencies/avatar_tree.py`): запрос к ≥2 аватарам
резолвится только внутри дерева единственного корня; аватары вне корня дают
`HTTP 400 ERR.DS_API.DS_CONFIG.UNBOUND_AVATAR`, а Preview-панель датасета с
несколькими независимыми источниками падает с `KeyError` (ранги строятся
только от корня). Validate/save принудительно оставляет `is_root=True` лишь
у первого аватара. Поэтому «мульти-рутовые» датасеты (несколько независимых
деревьев в одном) **не используются** – каждый датасет содержит одно дерево
с одним корнем. Логические группы датасетов (4 вкладки дашборда) покрыты
префиксами имён; на вкладку дашборда можно выносить несколько датасетов и
связывать их общими селекторами по одноимённым полям
(`department_name`, `user_segment` и т.п.).

Правила моделирования (ревью 14.12):

- join только **N:1 / 1:1** по уникальным ключам (LEFT) – без fanout строк;
  агрегаты разных уровней (департамент vs полка) **не соединяются**
  (был бы 1:N fanout мер департамента); в `fct_aisle_summary` уже есть
  `department_id`/`department_name` – join с департаментами не нужен;
- меры `sum` – **только аддитивные счётчики** (`orders_count`, `times_ordered`,
  `total_items`, `new_users`…); неаддитивные `unique_users`/`active_users`/
  `returning_users`/`unique_buyers` (пре-агрегированные `COUNT(DISTINCT)`) и
  rates/avg остаются **измерениями** – SUM по ним завысил бы KPI в 10–30 раз;
- в N:1-справочнике (`fct_user_segments` при истории заказов) **мер sum нет** –
  только измерения для фильтра/группировки; иначе счётчики пользователя
  умножались бы на число его заказов (fanout агрегата);
- дубли измерений/счётчиков joined-таблиц скрыты (`hidden`).

| # | Датасет | Дерево | Меры (sum) |
|---|---------|--------|------------|
| 1 | 1. Заказы – дневные KPI | `fct_daily_orders_kpi` | orders_count, new_users, total_items, total_reordered_items |
| 2 | 1. Заказы – почасовые паттерны | `fct_hourly_order_patterns` | orders_count |
| 3 | 2. Категории – департаменты | `fct_department_summary` | products_count, times_ordered |
| 4 | 2. Категории – полки | `fct_aisle_summary` | products_count, times_ordered |
| 5 | 2. Товары – популярность, реордеры, корзина | `fct_product_popularity` ⟕ `fct_reorder_summary` ⟕ `fct_cart_position_analysis` (1:1 product_id) | times_ordered (pop), total_orders_with_product, reorder_count (reo), first_position_count (cart) |
| 6 | 3. Клиенты – профиль и сегменты | `dim_users` ⟕ `fct_user_segments` (1:1 user_id) | total_orders, total_distinct_products, total_order_items (dim_users; дубль total_items у segments скрыт) |
| 7 | 3. Клиенты – история заказов | `fct_user_order_history` ⟕ `fct_user_segments` (N:1 user_id, справочник без мер) | items_count, reordered_items_count |
| 8 | 3. Клиенты – когортное удержание | `fct_user_retention` | orders_count |
| 9 | 4. Market Basket Analysis | `fct_product_cooccurrence` | co_occurrence_count |

ID на локальном стенде Rigel (созданы 14.12.2026 **скриптом**): workbook
`bt021idd8c7it`, connection `p7egmb1m6trq7`; датасеты: `6ovb2ou1m2e8o`,
`8qxd4uru14t8q`, `2kr7yogrlgi8k`, `k29pg7tqtvyk2`, `8qxebew68hb0q`,
`q8fyt08z1ryw8`, `ucjzqocwy2xwc`, `sahxom25rlw8a`, `6ovb21cguab4o`.
На Algol ID будут другими – скрипт ищет сущности по именам; структура
датасетов на обоих стендах идентична (создаётся одним кодом).

## 4. Воспроизведение: `bi/provision_datalens.py`

Идемпотентный скрипт (stdlib Python 3.10+, без зависимостей) создаёт workbook,
connection и 9 датасетов через gateway RPC UI – те же, что использует браузер:
`signin` → `getStructureItems`/`createWorkbook` → `getWorkbookEntries` →
`verifyConnectionParams`/`createConnection` → `getSources` (parameter_hash) →
`validateDataset` (updates `add_source`/`add_source_avatar`/`add_avatar_relation`,
backend сам интроспектит таблицы и строит result_schema) → проставление
мер/hidden → `createDataset`. Существующие сущности пропускаются по имени.

Надёжность: fail-fast на отсутствующих в result_schema колонках спецификации
(опечатка/переименование в dbt) и на отсутствующих в `getSources` таблицах
(витрины не собраны); понятные `[error]` при недоступном DataLens
(`URLError`/`ConnectionError`); сверка после создания (поля/меры/связи/корни,
ожидается ровно 1 корень на датасет).

```bash
# из project/ – пароли через env (не через CLI: аргументы видны в ps aux):
set -a; source .env; set +a
python3 bi/provision_datalens.py
# другой хост/порт:
DATALENS_BASE_URL=http://192.168.10.109:8088 python3 bi/provision_datalens.py
```

`--base-url` по умолчанию читает `DATALENS_BASE_URL`, иначе `UI_PORT`
(дефолт 8088). Пароль `datalens_ro`: env `INSTACART_DATALENS_RO_PASSWORD`
(дефолт совпадает с `scripts/init.sql`).

Проверено 14.12 на Rigel: повторный запуск – 9×skip + сверка OK; create-путь –
все 9 датасетов созданы из чистого Python (после удаления старых версий),
структура идентична спецификации; временные копии для теста удалены.

## 5. Ограничения и особенности версии v2.9.0

1. **Однокорневая модель** (§3) – проектное решение, а не обход бага:
   мульти-рутовые датасеты в v2.9.0 ломают и Preview (`KeyError` в
   `avatar_tree.expand_required_avatar_ids`), и любые запросы вне корня
   (`UNBOUND_AVATAR`). Код идентичен в main `datalens-backend`. Upstream-issue
   подготовлен (текст – в сессии 14.12); смежный #363 (403 на превью чарта) –
   другой класс ошибки (auth), не наш случай.
2. **Транзиентный таймаут charts-engine** (`Promise timed out after 9500 ms`,
   workerpool UI) наблюдался один раз под серией быстрых ретраев; лечится
   повтором запроса. На idle-стенде не воспроизводится.
3. **Видимость метаданных чужих схем** в `getSources` – см. §2 (не утечка
   данных, читать нельзя).

## 6. Верификация 14.12.2026 (Rigel, полные данные 33.8M)

- `datalens_ro`: SELECT 18/18 объектов mart (вкл. 9 MV), `control.v_dq_summary`
  читается; `raw.orders` и `CREATE TABLE mart.*` – permission denied.
- Check connection: HTTP 200.
- **Preview всех 9 датасетов – данные без ошибок** (однокорневые деревья).
- **Чарты по всем joined-деревьям** (мастер, реальные запросы data-api):
  - Товары: `product_name × reorder_count + first_position_count` – все
    3 аватара (pop⟕reo⟕cart) в одном запросе, рендер;
  - История: `user_segment × items_count` (history⟕segments) – рендер,
    фильтр по сегменту работает;
  - Профиль: `user_segment × total_orders` (dim_users⟕segments) – рендер.
- **Анти-fanout (SQL, эталон 33 819 106 позиций / 3 346 083 заказа)**:
  `SUM(times_ordered)` департаментов = 33 819 106 (без join-умножения);
  popularity alone = joined = 33 819 106; dim_users alone = joined =
  3 346 083; history alone = joined = 33 819 106.
- Локально достроены 3 отсутствовавшие витрины (`dim_aisles`, `dim_departments`,
  `fct_aisle_summary` – след прерванного full-refresh 13.12):
  `dbt build --select ...` PASS=19/19, MV за 174 с.

## 7. Чеклист деплоя на Algol (после merge PR)

1. `git pull --ff-only` в `/opt/instacart-dwh`.
2. Идемпотентно применить `scripts/init.sql` к БД `instacart` (роль
   `datalens_ro` + гранты; роль кластерная – создаётся один раз).
3. Проверить, что порт `8088` (`UI_PORT`) свободен.
4. `docker compose -f /opt/instacart-dwh/project/infrastructure/docker-compose.yaml --profile datalens up -d`
   (останавливать airflow/monitoring не нужно – 64 GB). При exited(1) temporal –
   `docker start datalens-temporal` и повторить up (см. §1).
5. Из `project/` (пароли из `.env`, не через CLI-флаги – видны в `ps aux`):
   ```bash
   set -a; source .env; set +a
   python3 bi/provision_datalens.py
   ```
   Скрипт создаст workbook/connection/9 датасетов (`dwh-postgres:5432`
   резолвится внутри сети compose; `AUTH_ADMIN_PASSWORD` и
   `INSTACART_DATALENS_RO_PASSWORD` берутся из env).
6. UI `http://192.168.10.109:8088`: вход admin, Check connection, Preview
   каждого датасета и по одному чарту на joined-датасет (Товары/История/Профиль).
7. Дашборд и чарты: `python3 bi/provision_datalens_dashboards.py`
   (21 чарт + дашборд «Instacart DWH – Аналитика», идемпотентно по именам;
   `--recreate` пересоздаёт после правки спецификации). Проверить рендер
   4 вкладок и работу селекторов (Департамент / Сегмент / Тип дня / Период).
8. Экспорт workbook: `python3 bi/export_datalens_workbook.py`
   (артефакт `bi/exports/instacart-dwh-workbook.json`; пароль подключения
   в экспортированном JSON замаскирован backend'ом – `******`).
9. `combine-*` не трогать; prune запрещён (ограничение безопасности стенда).

## 8. Дашборд «Instacart DWH – Аналитика»

Один многовкладочный дашборд в workbook «Instacart DWH», 4 вкладки по
бизнес-сценариям (соответствуют префиксам датасетов 1.–4.). Создаётся
скриптом `bi/provision_datalens_dashboards.py` (21 чарт + дашборд).

| Вкладка | Чарты | Селекторы |
|---------|-------|-----------|
| 1. Executive Overview | 5 KPI-карточек (заказы 3 346 083, клиенты 206 209, позиции 33 819 106, средняя корзина 10,11, reorder rate 0,59); линия «заказы + корзина» (2 оси); heatmap «день недели × час» (pivot с градиентом, дни и часы в хронологическом порядке) | Период (date-range по `order_date`), Тип дня (`is_weekend`); к heatmap не применяются (ignore-связи, сноска на вкладке) |
| 2. Ассортимент и категории | бары: заказы и reorder rate по департаментам, топ-20 полок (порог `times_ordered >= 393793` = 20-е место), топ-20 товаров (`popularity_rank <= 20`), топ-20 по reorder rate (`>= 0.8281` при ≥1000 заказов); scatter «позиция в корзине vs reorder rate» (топ-1000 товаров); таблица топ-20 «первой необходимости» (≥1000 заказов) | Департамент (`department_name`, multi) |
| 3. Клиенты и удержание | donut по сегментам; таблица профиля сегментов (взвешенная корзина `SUM(items)/SUM(orders)`); линия «размер корзины по номеру заказа» (avg, купол: пик №30–40, спад у частых покупателей); когортная матрица retention (pivot с градиентом, precision 3) + сноска про синтетические даты | Сегмент клиента (`user_segment`, multi) |
| 4. Market Basket Analysis | таблицы топ-100 пар по частоте (без rank-фильтра – честный топ внутри департамента) и топ-50 по lift (support ≥ 0.001, precision 4); бары совместных покупок по департаментам | Департамент товара A (`department_name_a`, multi) |

Моделирование чартов:

- **KPI и средние**: формульные меры `SUM([total_items])/SUM([orders_count])`
  и `SUM([total_reordered_items])/SUM([total_items])` (calc_mode=formula) –
  взвешенные значения, а не среднее средних по дням; «Активные клиенты» –
  `COUNT(user_id)` по датасету профиля.
- **Меры-копии**: локальные quickFormula-копии полей датасета (новый guid +
  `updates add_field` + `datasetsPartialFields`) с агрегациями sum/avg/max/count –
  как это делает мастер UI. `max` по пре-агрегированным rates корректен:
  зерно витрин уникально (1 строка на департамент/товар/когорта×месяц).
- **Селекторы** – `group_control` на полях датасетов; применяются ко всем
  чартам вкладки, в датасете которых есть одноимённое поле (guid полей =
  имена колонок во всех датасетах, aliases не нужны). Кросс-датасетная
  фильтрация проверена: один селектор «Департамент» фильтрует датасеты
  департаментов, полок и товаров (`WHERE department_name IN (...)` в SQL).
  Исключения задаются `connections` kind=`ignore`: from = id **таба**
  виджета, to = id **внутреннего** селектора группы (серверная валидация
  `sdk/dash.ts` и dashkit `getMapItemsIgnores` работают именно с этими id).
  Так heatmap на вкладке 1 не реагирует на «Период»/«Тип дня»: его ось
  дней – сырой `order_dow` датасета, а не календарный dow синтетических дат
  (расхождение сумм 816 695 vs 1 022 986 объяснено сноской на вкладке).
- **Top-N бар-чартов** – только фильтрами в БД: `extraSettings.limit` в
  Wizard v2.9.0 обрезает лишь табличную пагинацию, не графики. Пороги
  подобраны по SQL как 20-е место на полном датасете (полки
  `times_ordered >= 393793`; reorder rate `>= 0.8281` при ≥1000 заказов;
  ровно по 20 строк, без ties на границе); топ товаров – `popularity_rank`.
- **Heatmap и retention** – pivot table с градиентом (`colorsConfig`:
  colorMode=gradient, gradientPalette=blue); «тепловая карта» заказов
  (день недели × час) реализована именно так – штатный тип `heatmap`
  в DataLens является гео-визуализацией и для этой задачи не подходит.
  Строки и колонки сортируются явно (`sort` ASC по `order_dow` /
  `order_hour_of_day` / `cohort_month` / `months_since_first`): без явной
  сортировки порядок колонок pivot не гарантирован.
- **Читаемость**: человекочитаемые заголовки полей (`title`/`fakeTitle` у
  мер и измерений), `formatting.precision`: 0 для счётчиков покупок,
  3 для retention (иначе 0.997 выглядит как 1,00 при тёмной ячейке
  градиента), 4 для support (иначе колонка целиком «0,00»).
- **Средняя корзина в профиле сегментов** – взвешенно
  `SUM([total_order_items])/SUM([total_orders])` (9,30 / 10,16 / 10,60 /
  9,64), а не `AVG(avg_basket_size)` по клиентам (завышал на ~0.25).
- **Сетка дашборда – 36 колонок** (defaults gravity-ui/dashkit: cols=36,
  rowHeight≈18 px), не 12; layout в спецификации задан в этих единицах.

Верификация 15–16.12.2026 (Rigel, полные данные): рендер всех 4 вкладок без
ошибок; KPI и фильтрованные значения сверены с SQL напрямую (например,
выходные заказы 816 695; январь-2025 × выходные = 5 907); фильтры селекторов
пушатся в SQL; топ-20 бары рендерят ровно 20 категорий; ignore-связь
подтверждена (KPI фильтруется, heatmap неизменен); топ-100 пар без
rank-фильтра показывает честный топ внутри выбранного департамента
(dairy eggs → 100 строк); donut раскрашен по сегментам (52.6/31.7/11.5/4.2%).

## 9. Артефакты BI для репозитория

- **Экспорт workbook**: `bi/exports/instacart-dwh-workbook.json` (~297 KB) –
  полный экспорт workbook «Instacart DWH» (connection + 9 датасетов +
  21 чарт + дашборд) через meta-manager RPC `startWorkbookExport` →
  `getWorkbookExportStatus` → `getWorkbookExportResult` (тот же формат,
  что кнопка Export в UI; `EXPORT_WORKBOOK_ENABLED=true`). Пароль
  подключения замаскирован backend'ом (`******`); скрипт дополнительно
  делает fail-fast при обнаружении секретов в экспорте. ID сущностей в
  экспорте – локального стенда; воспроизведение на другом стенде –
  скриптами provisioning по именам (§4, §8), не импортом экспорта.
- **Скриншоты вкладок** (полные данные, тёмная тема; пересняты на Algol
  16.12.2026 после финального полного прогона): `docs/images/`
  - `datalens_tab1_executive_overview.png` (1920×1480 – все 24 часа heatmap)
  - `datalens_tab2_assortment.png` (1760×2160)
  - `datalens_tab3_customers_retention.png` (1760×2160)
  - `datalens_tab4_market_basket.png` (1760×2160)
- Регенерация: `python3 bi/export_datalens_workbook.py` (экспорт);
  скриншоты снимаются в браузере с высоким viewport вместо fullPage
  (склейка fullPage в IAB ломается на длинных дашбордах). Тема UI v2.9.0
  следует системной `prefers-color-scheme` (переключателя в настройках
  нет); скриншоты сняты в тёмной теме стенда.

## 10. Особенности и ограничения v2.9.0 (дашборды)

1. **Таймаут charts-engine 9.5 с** (`Promise timed out after 9500 ms`,
   workerpool UI): графики по ~50k строк (топ товаров, scatter по всем
   товарам) детерминированно падают с HTTP 500, хотя SQL-запрос успешен.
   Лечение для графиков – пуш фильтра в БД: `popularity_rank <= 20/1000`
   или пороги по SQL (20-е место, см. §8). Семантика графиков с
   rank-фильтром: топы отбираются глобально, при фильтре по департаменту
   показывают пересечение (задокументировано сноской на вкладке 2).
   Таблицы (flatTable с пагинацией) обрабатывают 50k–600k строк штатно –
   поэтому топ-100 пар MBA работает без rank-фильтра и показывает честный
   топ внутри выбранного департамента.
2. **`defaults` селектора обязан содержать ключ поля** (`{fieldId: ""}`):
   GroupControl берёт имя параметра из `Object.keys(defaults)[0]`; пустой
   `{}` ломает применение селектора к чартам (проверено на стенде:
   значение выбирается, state меняется, но чарты не перезапрашиваются).
3. **Donut/pie**: измерение-раскраска кладётся в placeholder `colors`
   визуализации (top-level `colors` пустой), `highchartsId='pie'` и
   `settings.axisModeMap` (`discrete` для colors, `continuous` для measures)
   обязательны – иначе все срезы одного цвета.
4. **Обновление чарта** через `PUT/POST /api/charts/v1/charts/{id}` требует
   `mode: "publish"`: `mode: "save"` сохраняет черновик, дашборд продолжает
   рендерить опубликованную ревизию (баннер «draft version» в мастере).
5. **RPC создания**: чарты – `POST /api/charts/v1/charts` (charts-engine;
   gateway-действие `mix/__createWizardChart__` в v2.9.0 помечено WIP и не
   зарегистрировано); дашборд – `gateway/root/mix/createDashboardV1`;
   удаление – `mix/deleteWizardChart` / `mix/deleteDashboard` (приватное
   `us/_deleteUSEntry` в gateway не зарегистрировано).
6. **`extraSettings.limit` – пагинация таблиц**, не Top-N графиков:
   bar/column/line рендерят все строки выборки. Top-N для баров делается
   фильтрами (ранг витрины или порог по SQL), см. §8.
7. **Endpoints connections**: серверная валидация (`sdk/dash.ts`) принимает
   только id табов виджетов и id селекторов (для group_control – внутренних
   элементов группы); связь «item виджета → item группы» отвергается с
   «Items … could not be in connection».
8. **Pivot без явной сортировки** не гарантирует порядок колонок/строк
   (наблюдался порядок по мере); хронология задаётся `sort` ASC по
   числовому/датному полю, включённому в placeholder.
9. **Тема UI** следует системной `prefers-color-scheme`; пользовательского
   переключателя в open-source v2.9.0 нет (Settings: General/Users/Palettes).
