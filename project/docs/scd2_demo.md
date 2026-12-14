# Управляемая демонстрация SCD Type 2 (`dds.dim_users`)

> Воспроизводимый мини-сценарий для защиты проекта (TODO 2.6, `notes.md#N9`).
> Запуск: `bash scripts/demo_scd2.sh` из `project/` (стек поднят, ~2–3 минуты).
> Демо-БД `instacart_scd2_demo` изолирована от рабочих `instacart` и `instacart_smoke`.

---

## 1. Зачем нужно демо

В рабочем прогоне у каждого пользователя в `dds.dim_users` **ровно одна актуальная
версия и ноль закрытых**. Это не дефект, а следствие ключевого инварианта
партиционирования: `batch_num = user_id % 30`, все заказы пользователя приходят
в одном батче и обрабатываются за один проход. SCD2-механика при этом полностью
реализована и покрыта тестами — просто на статичном датасете ей нечего закрывать.

Единственный легитимный сценарий появления истории при этом инварианте —
**повторная доставка батча с новыми данными** (идемпотентный
`DELETE WHERE _batch_num = N` + `COPY`, как в `instacart_batch_load_v2`):
«опоздавшие» заказы пользователя меняют его агрегаты, и текущая версия закрывается.
Демо воспроизводит именно этот сценарий.

## 2. Сценарий

Фикстура: [`tests/fixtures/seed_scd2_demo.sql`](../tests/fixtures/seed_scd2_demo.sql).
Пользователь **30** (батч 0) — меняется; пользователь **60** (батч 0) — контроль,
не меняется. Якорь синтетических дат фиксирован: `order_anchor_date = 2026-01-15`.

| Этап | Данные | Действие | Ожидание в `dds.dim_users` |
|---|---|---|---|
| 1 | Батч 0: у пользователя 30 заказы 1001–1003 (3 заказа, 6 позиций) | `dbt build --full-refresh --select staging dds --exclude tag:mart` | v1: `valid_from 2025-12-25`, `valid_to NULL`, `current_flag true`, `total_orders 3` |
| 2 | Перезагрузка батча 0 + «опоздавший» заказ 1004 (4 заказа, 8 позиций) | `dbt build` (incremental, `batch_num = 0`) | v1 **закрыта**: `valid_to 2026-01-15`, `current_flag false`, агрегаты 3/6 сохранены; v2: `valid_from 2026-01-15`, `valid_to NULL`, `current_flag true`, `total_orders 4`. У пользователя 60 по-прежнему одна версия |
| 3 | Данные не меняются | повторный `dbt build` | Новых версий нет — всего 3 строки (идемпотентность `delete+insert` по `user_sk`) |
| 4 | — | `dbt run --select dim_users_current` | `mart.dim_users` (view `WHERE current_flag = true`) — ровно 1 строка на пользователя, у 30 — актуальные 4 заказа |

На каждом этапе `dbt build` прогоняет **все dbt-тесты слоёв staging/dds**, включая
SCD2-инварианты (`tests/dds/`):

- `assert_dim_users_one_current_flag_per_user` — не более одной текущей версии;
- `assert_dim_users_current_flag_valid_to_null` — у текущей версии `valid_to IS NULL`;
- `assert_dim_users_closed_flag_valid_to_not_null` — у закрытой версии `valid_to` заполнен;
- `assert_dim_users_versions_do_not_overlap` — интервалы версий не пересекаются;
- `assert_dim_users_valid_range` — `valid_from <= valid_to`;
- `assert_dim_users_totals_non_negative` — агрегаты неотрицательны.

Дополнительно скрипт проверяет конкретные даты/агрегаты bash-assert-ами
(см. `scripts/demo_scd2.sh`) — падение любого из них прерывает демо с `FAIL`.

## 3. Механика SCD2 в `dim_users` (что показать комиссии)

Модель: [`dbt/instacart_dwh/models/dds/dim_users.sql`](../dbt/instacart_dwh/models/dds/dim_users.sql)
(incremental, `delete+insert`, `unique_key = user_sk`).

1. **Срез затронутых пользователей**: `affected_users` — только пользователи
   текущего батча (`src_batch_num = :batch_num`), но их заказы читаются целиком
   (`scoped_orders`) — агрегаты считаются по полной истории пользователя.
2. **Детекция изменений** (`compare`): `IS DISTINCT FROM` по `first_order_date`,
   `last_order_date`, `total_orders`, `total_distinct_products`, `total_order_items`.
   `src_batch_num` — только lineage, в детекцию не входит.
3. **Границы версий — по датам заказов, а не по времени загрузки**:
   `valid_from` новой версии = `last_order_date` пользователя (если он новее
   `valid_from` текущей версии); закрытая версия получает `valid_to = valid_from`
   новой. Интервалы `[valid_from, valid_to)` смежны и не пересекаются.
   В демо добавление заказа 1004 сдвигает всю синтетическую ось дат пользователя
   (якорь фиксирован), поэтому меняются и `first_order_date`, и агрегаты.
4. **Суррогатный ключ версии**: `user_sk = md5(user_id || '|' || valid_from)` —
   детерминирован, повторный прогон без изменений не плодит дубликаты
   (`delete+insert` по `user_sk` с пустым набором изменений — no-op).
5. **Закрытие версии** возможно только если `new_last_order_date > existing.valid_from`
   (`closed_rows`) — защита от вырожденных интервалов при неизменившейся дате.
6. **BI-слой**: `mart.dim_users` (`dim_users_current.sql`, view) отдаёт только
   `current_flag = true` — витрины и дашборды не видят историю, она хранится в dds.

## 4. Запуск и ожидаемый вывод

```bash
cd project
bash scripts/demo_scd2.sh           # полный цикл, БД остаётся для инспекции
bash scripts/demo_scd2.sh --drop    # полный цикл + DROP демо-БД в конце
```

Ожидаемый финал:

```text
SCD2 DEMO OK: закрытие версии, открытие новой, контроль неизменённого пользователя и идемпотентность подтверждены
```

История версий после этапа 2 (выводится скриптом):

```text
 user_id | user_sk  | valid_from |  valid_to  | current_flag | total_orders | total_order_items
---------+----------+------------+------------+--------------+--------------+-------------------
      30 | <md5…>   | 2025-12-25 | 2026-01-15 | f            |            3 |                 6
      30 | <md5…>   | 2026-01-15 |            | t            |            4 |                 8
      60 | <md5…>   | 2026-01-05 |            | t            |            2 |                 4
```

Инспекция вручную после демо:

```bash
docker exec -it dwh-postgres psql -U instacart -d instacart_scd2_demo
```

```sql
SELECT * FROM dds.dim_users ORDER BY user_id, valid_from;
SELECT * FROM mart.dim_users ORDER BY user_id;
```

## 5. Тезисы для защиты

- «SCD2 реализован полноценно: детекция изменений, закрытие версии, суррогатные
  ключи, инварианты под тестами. На полных данных закрытых версий ноль **по
  построению** — инвариант `user_id % 30` гарантирует complete-history-per-batch;
  это осознанный выбор ради корректности инкрементальных агрегатов и оконных
  функций, а не упрощение модели».
- «Демо показывает единственный сценарий, где история возникает при этом
  инварианте: повторная доставка батча с опоздавшими данными — ровно то, что
  делает продакшн-DAG загрузки. Версия закрывается, агрегаты старой версии
  сохраняются, BI видит только актуальную».
- «Повторный прогон без изменений не создаёт версий — идемпотентность
  подтверждена третьим этапом».

## 6. Связанные артефакты

- Скрипт: [`scripts/demo_scd2.sh`](../scripts/demo_scd2.sh)
- Фикстура: [`tests/fixtures/seed_scd2_demo.sql`](../tests/fixtures/seed_scd2_demo.sql)
- Модель: [`dbt/instacart_dwh/models/dds/dim_users.sql`](../dbt/instacart_dwh/models/dds/dim_users.sql)
- Smoke-контур (отдельный, не затрагивается демо): [`scripts/smoke_dbt.sh`](../scripts/smoke_dbt.sh)
- Карточки данных (контракт `dds.dim_users`): [`docs/data_cards.md`](data_cards.md)