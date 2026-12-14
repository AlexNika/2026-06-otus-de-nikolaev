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
`AUTH_ADMIN_PASSWORD`. На Rigel (WSL2 16 GB) на время работы DataLens
допустимо остановить airflow/monitoring (`docker stop ...`); на MS-01
(64 GB) ресурсов достаточно для полного стека.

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
- `ALTER DEFAULT PRIVILEGES IN SCHEMA mart` — будущие объекты dbt (в т.ч.
  после full-refresh с rename-танцем `__dbt_backup`) получают `SELECT`
  автоматически;
- `USAGE` на `control` + `SELECT` только на `control.v_dq_summary` и
  `control.v_dq_latest_failures` (агрегированная история DQ для технического
  экрана; сама `control.dq_test_results` недоступна);
- **нет** доступа к `raw`/`staging`/`dds` и никаких прав на запись — проверено
  негативными тестами (`permission denied for schema raw`, `CREATE TABLE`
  запрещён).

`Check connection` (`verifyConnectionParams`) — HTTP 200. Raw SQL level: `off`
(датасеты только из таблиц, субзапросы не используются).

## 3. Датасеты (4 шт., workbook «Instacart DWH»)

Зерно витрин различается, поэтому датасеты — **мульти-рутовые**: независимые
деревья источников в одном датасете; join только по уникальным ключам
(N:1 / 1:1, LEFT), fanout исключён. Аддитивные счётчики — меры `sum`;
rates/avg остаются измерениями (усреднять средние по дням некорректно —
числитель/знаменатель есть в витринах, см. комментарии dbt-моделей).
Дубли измерений joined-таблиц скрыты (`hidden`), DataLens сам добавляет
суффиксы `(1)/(2)` к одноимённым полям разных источников.

| # | Датасет | Источники и связи | Меры (sum) |
|---|---------|-------------------|------------|
| 1 | Обзор и динамика заказов | `fct_daily_orders_kpi` (root) + `fct_hourly_order_patterns` (root), **без join** (разное зерно: дата vs dow×час) | orders_count, unique_users (hourly); orders_count, active_users, new_users, returning_users, total_items, total_reordered_items (daily) |
| 2 | Товарная аналитика | `fct_department_summary` (root) ⟕ `fct_aisle_summary` (department_id); `fct_product_popularity` (root) ⟕ `fct_reorder_summary` ⟕ `fct_cart_position_analysis` (product_id, 1:1) | products_count, times_ordered, unique_buyers (dept/aisle); times_ordered, unique_buyers (pop); total_orders_with_product, reorder_count (reo); times_ordered, unique_buyers, first_position_count (cart) |
| 3 | Поведение клиентов и удержание | `dim_users` (root) ⟕ `fct_user_segments` (user_id, 1:1); `fct_user_order_history` (root) ⟕ второй avatar `fct_user_segments` (user_id, N:1); `fct_user_retention` (root) | total_orders, total_distinct_products, total_order_items (dim_users); total_orders, total_items (segments); items_count, reordered_items_count (history); orders_count (retention) |
| 4 | Market Basket Analysis | `fct_product_cooccurrence` (root) | co_occurrence_count |

ID на локальном стенде Rigel (созданы 14.12.2026): workbook `bt021idd8c7it`,
connection `p7egmb1m6trq7`, датасеты `4mtwpi7emwvkm`, `ucjonkzrvfygc`,
`tbinupmo3m6eb`, `zhoq77z9876eh`. На MS-01 ID будут другими — скрипт
provisioning ищет сущности по именам.

## 4. Воспроизведение: `bi/provision_datalens.py`

Идемпотентный скрипт (stdlib Python 3.10+, без зависимостей) создаёт workbook,
connection и 4 датасета через gateway RPC UI — те же, что использует браузер:
`signin` → `getStructureItems`/`createWorkbook` → `getWorkbookEntries` →
`verifyConnectionParams`/`createConnection` → `getSources` (parameter_hash) →
`validateDataset` (updates `add_source`/`add_source_avatar`/`add_avatar_relation`,
backend сам интроспектит таблицы и строит result_schema) → проставление
мер/hidden → `createDataset`. Существующие сущности пропускаются по имени.

```bash
# из project/ (локальный стенд):
python bi/provision_datalens.py
# MS-01 / другой хост:
python bi/provision_datalens.py --base-url http://192.168.10.109:8088 \
    --admin-password "$AUTH_ADMIN_PASSWORD"
```

Пароль `datalens_ro`: `--db-password` / env `INSTACART_DATALENS_RO_PASSWORD`
(дефолт совпадает с `scripts/init.sql`). Скрипт печатает итоговую сверку
(поля/меры/связи каждого датасета через `getDatasetByVersion`).

Проверено 14.12 на Rigel: повторный запуск — 4×skip + сверка OK; create-путь —
временный датасет создан из чистого Python (16 полей / 1 мера, идентично
UI-версии) и удалён.

## 5. Ограничения версии v2.9.0 (приняты осознанно)

1. **Preview-панель редактора датасета не работает для мульти-рутовых
   датасетов**: data-api падает с `KeyError` в `avatar_tree.expand_required_avatar_ids`
   (ранги строятся только от первого корня, `get_root_avatar_strict`).
   Код идентичен в main `datalens-backend` — не исправлено ни в одной
   open-source версии. **Чарты и дашборды работают**: запрос по полям одного
   дерева резолвится корректно (проверено: D1 daily-KPI, D2 popularity+join,
   D3 segments — HTTP 200 и рендер). Данные датасетов проверяются чартами,
   а не Preview-панелью.
2. **Одноимённые поля разных источников** получают суффиксы `(1)/(2)` и
   уникальные guid глобально по датасету. В мастере чартов поле «times_ordered»
   без суффикса может принадлежать другому дереву, чем кажется по имени —
   кросс-деревьевый запрос даёт 500. Выбирать поля одного источника (в списке
   полей мастер показывает источник при наведении; суффиксы соответствуют
   порядку источников в датасете).
3. **Транзиентный таймаут charts-engine** (`Promise timed out after 9500 ms`,
   workerpool UI) наблюдался один раз под серией быстрых ретраев; лечится
   повтором запроса. На idle-стенде не воспроизводится.

## 6. Верификация 14.12.2026 (Rigel, полные данные 33.8M)

- `datalens_ro`: SELECT 18/18 объектов mart (вкл. 9 MV), `control.v_dq_summary`
  читается; `raw.orders` и `CREATE TABLE mart.*` — permission denied.
- Check connection: HTTP 200.
- Превью single-table датасета (D4): реальные строки cooccurrence (топ-пары
  бананов, lift и т.д.).
- Чарты: D1 `order_date × orders_count` (200), D2 `product_name × times_ordered (2)`
  (рендер, 319 SVG), D3 `user_segment × total_orders` (рендер, 379 SVG).
- Локально достроены 3 отсутствовавшие витрины (`dim_aisles`, `dim_departments`,
  `fct_aisle_summary` — след прерванного full-refresh 13.12, notes.md#N17):
  `dbt build --select ...` PASS=19/19, MV за 174 с.

## 7. Чеклист деплоя на MS-01 (после merge PR)

1. `git pull --ff-only` в `/opt/instacart-dwh`.
2. Идемпотентно применить `scripts/init.sql` к БД `instacart` (роль
   `datalens_ro` + гранты; роль кластерная — создаётся один раз).
3. Проверить, что порт `8088` свободен.
4. `docker compose -f /opt/instacart-dwh/project/infrastructure/docker-compose.yaml --profile datalens up -d`
   (останавливать airflow/monitoring не нужно — 64 GB). При exited(1) temporal —
   `docker start datalens-temporal` и повторить up (см. §1).
5. Из `project/`: `python bi/provision_datalens.py --admin-password <AUTH_ADMIN_PASSWORD из .env>`
   (скрипт создаст workbook/connection/4 датасета; `dwh-postgres:5432` резолвится
   внутри сети compose).
6. UI `http://192.168.10.109:8088`: вход admin, Check connection, по одному
   чарту на датасет (поля одного источника, §5.2).
7. `combine-*` не трогать; prune запрещён (AGENTS.md).