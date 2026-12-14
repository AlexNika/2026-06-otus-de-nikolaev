# DataLens: подключение к DWH и датасеты (TODO 4.1–4.3)

BI-слой проекта: open-source DataLens поверх витрин `mart.*` DWH Instacart.
Дашборды — отдельный этап (TODO 4.4); здесь зафиксированы стек, подключение,
структура датасетов и способ их воспроизведения.

## 1. Стек и выбор версии

Стек — vendored open-source compose (`infrastructure/docker-compose-datalens.yaml`,
9 контейнеров под профилем `datalens`), релиз **v2.9.0** (ui 0.3831.0,
control-api/data-api 0.2457.0, us 1.39.0, auth 0.27.0, meta-manager 0.52.0,
temporal 1.27.2, postgres 16-1.3.0).

**Решение 14.12.2026 (владелец): остаёмся на v2.9.0.** Версия «26.10.0» из
changelog datalens.ru — коммерческий Yandex DataLens On-Premises (другой
дистрибутив: годовая нумерация, лицензия, приватный registry образов).
Последний open-source релиз `datalens-tech/datalens` — v2.9.0 (18.02.2026),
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
все контейнеры healthy — останавливать airflow/monitoring не обязательно
(допустимо при нехватке RAM, но не требуется).

**Особенность первого старта**: `datalens-temporal` может выйти с `exited (1)`
(«postgres server is not available»), если `datalens-postgres` ещё инициализирует
demo-данные. Лечение: `docker start datalens-temporal`, дождаться `healthy`,
повторить `docker compose --profile datalens up -d`.

## 2. Подключение к DWH (read-only)

Connection **«Instacart DWH (mart)»** (workbook «Instacart DWH»):
host `dwh-postgres`, port `5432`, database `instacart`, user **`datalens_ro`**.

Роль создаётся в `scripts/init.sql` (идемпотентный DO-блок, демо-пароль
`datalens_ro_secret`, ротация — `ALTER ROLE datalens_ro PASSWORD '...'`):

- `USAGE` + `SELECT` на все таблицы/MV схемы `mart` (18/18 витрин);
- `ALTER DEFAULT PRIVILEGES FOR ROLE instacart IN SCHEMA mart` — будущие
  объекты dbt (в т.ч. после full-refresh с rename-танцем `__dbt_backup`)
  получают `SELECT` автоматически; `FOR ROLE instacart` привязывает правило
  к владельцу объектов dbt (= `INSTACART_DATASOURCE_USERNAME`), а не к
  `CURRENT_USER` запуска init.sql;
- `USAGE` на `control` + `SELECT` только на `control.v_dq_summary` и
  `control.v_dq_latest_failures` (агрегированная история DQ для технического
  экрана; сама `control.dq_test_results` недоступна);
- **нет** доступа к `raw`/`staging`/`dds` и никаких прав на запись — проверено
  негативными тестами (`permission denied for schema raw`, `CREATE TABLE`
  запрещён).

`Check connection` (`verifyConnectionParams`) — HTTP 200. Raw SQL level: `off`
(датасеты только из таблиц, субзапросы не используются).

**Видимость метаданных (не утечка данных)**: `getSources` под `datalens_ro`
показывает имена таблиц всех схем (40 объектов, включая `raw.*`/`dds.*`) —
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
деревьев в одном) **не используются** — каждый датасет содержит одно дерево
с одним корнем. Логические группы TODO 4.3 (4 вкладки дашборда) покрыты
префиксами имён; на вкладку дашборда можно выносить несколько датасетов и
связывать их общими селекторами по одноимённым полям
(`department_name`, `user_segment` и т.п.).

Правила моделирования (ревью 14.12):

- join только **N:1 / 1:1** по уникальным ключам (LEFT) — без fanout строк;
  агрегаты разных уровней (департамент vs полка) **не соединяются**
  (был бы 1:N fanout мер департамента); в `fct_aisle_summary` уже есть
  `department_id`/`department_name` — join с департаментами не нужен;
- меры `sum` — **только аддитивные счётчики** (`orders_count`, `times_ordered`,
  `total_items`, `new_users`…); неаддитивные `unique_users`/`active_users`/
  `returning_users`/`unique_buyers` (пре-агрегированные `COUNT(DISTINCT)`) и
  rates/avg остаются **измерениями** — SUM по ним завысил бы KPI в 10–30 раз;
- в N:1-справочнике (`fct_user_segments` при истории заказов) **мер sum нет** —
  только измерения для фильтра/группировки; иначе счётчики пользователя
  умножались бы на число его заказов (fanout агрегата);
- дубли измерений/счётчиков joined-таблиц скрыты (`hidden`).

| # | Датасет | Дерево | Меры (sum) |
|---|---------|--------|------------|
| 1 | 1. Заказы — дневные KPI | `fct_daily_orders_kpi` | orders_count, new_users, total_items, total_reordered_items |
| 2 | 1. Заказы — почасовые паттерны | `fct_hourly_order_patterns` | orders_count |
| 3 | 2. Категории — департаменты | `fct_department_summary` | products_count, times_ordered |
| 4 | 2. Категории — полки | `fct_aisle_summary` | products_count, times_ordered |
| 5 | 2. Товары — популярность, реордеры, корзина | `fct_product_popularity` ⟕ `fct_reorder_summary` ⟕ `fct_cart_position_analysis` (1:1 product_id) | times_ordered (pop), total_orders_with_product, reorder_count (reo), first_position_count (cart) |
| 6 | 3. Клиенты — профиль и сегменты | `dim_users` ⟕ `fct_user_segments` (1:1 user_id) | total_orders, total_distinct_products, total_order_items (dim_users; дубль total_items у segments скрыт) |
| 7 | 3. Клиенты — история заказов | `fct_user_order_history` ⟕ `fct_user_segments` (N:1 user_id, справочник без мер) | items_count, reordered_items_count |
| 8 | 3. Клиенты — когортное удержание | `fct_user_retention` | orders_count |
| 9 | 4. Market Basket Analysis | `fct_product_cooccurrence` | co_occurrence_count |

ID на локальном стенде Rigel (созданы 14.12.2026 **скриптом**): workbook
`bt021idd8c7it`, connection `p7egmb1m6trq7`; датасеты: `6ovb2ou1m2e8o`,
`8qxd4uru14t8q`, `2kr7yogrlgi8k`, `k29pg7tqtvyk2`, `8qxebew68hb0q`,
`q8fyt08z1ryw8`, `ucjzqocwy2xwc`, `sahxom25rlw8a`, `6ovb21cguab4o`.
На MS-01 ID будут другими — скрипт ищет сущности по именам; структура
датасетов на обоих стендах идентична (создаётся одним кодом).

## 4. Воспроизведение: `bi/provision_datalens.py`

Идемпотентный скрипт (stdlib Python 3.10+, без зависимостей) создаёт workbook,
connection и 9 датасетов через gateway RPC UI — те же, что использует браузер:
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
# из project/ — пароли через env (не через CLI: аргументы видны в ps aux):
set -a; source .env; set +a
python3 bi/provision_datalens.py
# другой хост/порт:
DATALENS_BASE_URL=http://192.168.10.109:8088 python3 bi/provision_datalens.py
```

`--base-url` по умолчанию читает `DATALENS_BASE_URL`, иначе `UI_PORT`
(дефолт 8088). Пароль `datalens_ro`: env `INSTACART_DATALENS_RO_PASSWORD`
(дефолт совпадает с `scripts/init.sql`).

Проверено 14.12 на Rigel: повторный запуск — 9×skip + сверка OK; create-путь —
все 9 датасетов созданы из чистого Python (после удаления старых версий),
структура идентична спецификации; временные копии для теста удалены.

## 5. Ограничения и особенности версии v2.9.0

1. **Однокорневая модель** (§3) — проектное решение, а не обход бага:
   мульти-рутовые датасеты в v2.9.0 ломают и Preview (`KeyError` в
   `avatar_tree.expand_required_avatar_ids`), и любые запросы вне корня
   (`UNBOUND_AVATAR`). Код идентичен в main `datalens-backend`. Upstream-issue
   подготовлен (текст — в сессии 14.12); смежный #363 (403 на превью чарта) —
   другой класс ошибки (auth), не наш случай.
2. **Транзиентный таймаут charts-engine** (`Promise timed out after 9500 ms`,
   workerpool UI) наблюдался один раз под серией быстрых ретраев; лечится
   повтором запроса. На idle-стенде не воспроизводится.
3. **Видимость метаданных чужих схем** в `getSources` — см. §2 (не утечка
   данных, читать нельзя).

## 6. Верификация 14.12.2026 (Rigel, полные данные 33.8M)

- `datalens_ro`: SELECT 18/18 объектов mart (вкл. 9 MV), `control.v_dq_summary`
  читается; `raw.orders` и `CREATE TABLE mart.*` — permission denied.
- Check connection: HTTP 200.
- **Preview всех 9 датасетов — данные без ошибок** (однокорневые деревья).
- **Чарты по всем joined-деревьям** (мастер, реальные запросы data-api):
  - Товары: `product_name × reorder_count + first_position_count` — все
    3 аватара (pop⟕reo⟕cart) в одном запросе, рендер;
  - История: `user_segment × items_count` (history⟕segments) — рендер,
    фильтр по сегменту работает;
  - Профиль: `user_segment × total_orders` (dim_users⟕segments) — рендер.
- **Анти-fanout (SQL, эталон 33 819 106 позиций / 3 346 083 заказа)**:
  `SUM(times_ordered)` департаментов = 33 819 106 (без join-умножения);
  popularity alone = joined = 33 819 106; dim_users alone = joined =
  3 346 083; history alone = joined = 33 819 106.
- Локально достроены 3 отсутствовавшие витрины (`dim_aisles`, `dim_departments`,
  `fct_aisle_summary` — след прерванного full-refresh 13.12, notes.md#N17):
  `dbt build --select ...` PASS=19/19, MV за 174 с.

## 7. Чеклист деплоя на MS-01 (после merge PR)

1. `git pull --ff-only` в `/opt/instacart-dwh`.
2. Идемпотентно применить `scripts/init.sql` к БД `instacart` (роль
   `datalens_ro` + гранты; роль кластерная — создаётся один раз).
3. Проверить, что порт `8088` (`UI_PORT`) свободен.
4. `docker compose -f /opt/instacart-dwh/project/infrastructure/docker-compose.yaml --profile datalens up -d`
   (останавливать airflow/monitoring не нужно — 64 GB). При exited(1) temporal —
   `docker start datalens-temporal` и повторить up (см. §1).
5. Из `project/` (пароли из `.env`, не через CLI-флаги — видны в `ps aux`):
   ```bash
   set -a; source .env; set +a
   python3 bi/provision_datalens.py
   ```
   Скрипт создаст workbook/connection/9 датасетов (`dwh-postgres:5432`
   резолвится внутри сети compose; `AUTH_ADMIN_PASSWORD` и
   `INSTACART_DATALENS_RO_PASSWORD` берутся из env).
6. UI `http://192.168.10.109:8088`: вход admin, Check connection, Preview
   каждого датасета и по одному чарту на joined-датасет (Товары/История/Профиль).
7. `combine-*` не трогать; prune запрещён (AGENTS.md).