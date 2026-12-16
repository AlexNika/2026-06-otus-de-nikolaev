#!/usr/bin/env python3
"""Идемпотентное provisioning DataLens поверх витрин mart.* (TODO 4.2/4.3).

Создаёт (или находит существующие) workbook, PostgreSQL-подключение под
read-only пользователем datalens_ro и 9 однокорневых датасетов — по одному
дереву источников на датасет (модель DataLens v2.9.0 однокорневая: запросы
к аватарам вне единственного корня падают с UNBOUND_AVATAR, поэтому
«мульти-рутовые» датасеты не используются, см. docs/datalens.md §3):

  1. Заказы — дневные KPI            fct_daily_orders_kpi
  2. Заказы — почасовые паттерны     fct_hourly_order_patterns
  3. Категории — департаменты        fct_department_summary
  4. Категории — полки               fct_aisle_summary (department_name уже внутри)
  5. Товары — популярность/реордеры/корзина
                                     fct_product_popularity ⟕ fct_reorder_summary
                                     ⟕ fct_cart_position_analysis (1:1 product_id)
  6. Клиенты — профиль и сегменты    dim_users ⟕ fct_user_segments (1:1 user_id)
  7. Клиенты — история заказов       fct_user_order_history ⟕ fct_user_segments
                                     (N:1 user_id; segments — только измерения!)
  8. Клиенты — когортное удержание   fct_user_retention
  9. Market Basket Analysis          fct_product_cooccurrence

Правила моделирования (ревью 14.12):
  * join только N:1 / 1:1 по уникальным ключам — без fanout строк;
    агрегаты разных уровней (департамент vs полка) НЕ соединяются;
  * меры sum — только аддитивные счётчики (orders_count, times_ordered,
    total_items, new_users и т.п.); неаддитивные unique_*/active_users/
    returning_users/unique_buyers и rates/avg остаются измерениями;
  * в N:1-справочнике (segments при истории заказов) мер sum нет —
    иначе счётчики пользователя умножаются на число его заказов.

Работает через gateway RPC UI DataLens (open-source v2.9.0, образы запинены в
infrastructure/docker-compose-datalens.yaml): /gateway/auth/auth/signin,
/gateway/root/us/* и /gateway/root/bi/*. Публичного документированного API в
open-source нет (experimental public API /api/v1 требует отдельного включения),
поэтому используются те же RPC, что и UI — формат проверен на живом стенде.

Зависимости: только стандартная библиотека Python 3.10+ (urllib + cookiejar).

Запуск (из project/, пароли через env, не через CLI — видны в ps):
  set -a; source .env; set +a
  python3 bi/provision_datalens.py

Пароль datalens_ro по умолчанию совпадает с scripts/init.sql (демо-стенд);
при ротации — ALTER ROLE datalens_ro PASSWORD '...' и env
INSTACART_DATALENS_RO_PASSWORD.

Идемпотентность: workbook/connection/датасеты ищутся по имени в workbook;
существующие пропускаются (без обновления). Повторный запуск безопасен.
"""

from __future__ import annotations

import argparse
import http.cookiejar
import json
import os
import sys
import urllib.error
import urllib.request
import uuid

# --- Спецификации датасетов -------------------------------------------------
# avatar: table — таблица mart.*; первый avatar без join = единственный корень;
# join: {"left": <индекс avatar-а>, "column": <колонка в обеих таблицах>} —
#       LEFT JOIN, только N:1 / 1:1 по уникальным ключам (без fanout);
# measures — колонки, переводимые в MEASURE с агрегацией sum: ТОЛЬКО
#       аддитивные счётчики; неаддитивные (unique_*, active_users,
#       returning_users) и rates/avg остаются DIMENSION;
# hidden — дубли измерений/счётчиков joined-таблиц, скрываемые из списка полей.

DATASETS: list[dict] = [
    {
        "name": "1. Заказы — дневные KPI",
        "avatars": [
            {"table": "fct_daily_orders_kpi",
             "measures": ["orders_count", "new_users", "total_items",
                          "total_reordered_items"]},
            # active_users/returning_users — неаддитивные (user-days), измерения
        ],
    },
    {
        "name": "1. Заказы — почасовые паттерны",
        "avatars": [
            {"table": "fct_hourly_order_patterns",
             "measures": ["orders_count"]},
            # unique_users — неаддитивный COUNT(DISTINCT), измерение
        ],
    },
    {
        "name": "2. Категории — департаменты",
        "avatars": [
            {"table": "fct_department_summary",
             "measures": ["products_count", "times_ordered"]},
            # unique_buyers — неаддитивный, измерение
        ],
    },
    {
        "name": "2. Категории — полки",
        "avatars": [
            # department_id/department_name уже внутри витрины — join с
            # fct_department_summary не нужен (был бы 1:N fanout мер департамента)
            {"table": "fct_aisle_summary",
             "measures": ["products_count", "times_ordered"]},
        ],
    },
    {
        "name": "2. Товары — популярность, реордеры, корзина",
        "avatars": [
            {"table": "fct_product_popularity",
             "measures": ["times_ordered"]},
            {"table": "fct_reorder_summary",
             "join": {"left": 0, "column": "product_id"},
             "measures": ["total_orders_with_product", "reorder_count"],
             "hidden": ["product_id", "product_name", "aisle_id", "aisle_name",
                        "department_id", "department_name"]},
            {"table": "fct_cart_position_analysis",
             "join": {"left": 0, "column": "product_id"},
             "measures": ["first_position_count"],
             "hidden": ["product_id", "product_name", "aisle_id", "aisle_name",
                        "department_id", "department_name",
                        # дубли метрик popularity/reorder (то же зерно product):
                        "avg_cart_position", "reorder_rate",
                        "times_ordered", "unique_buyers"]},
        ],
    },
    {
        "name": "3. Клиенты — профиль и сегменты",
        "avatars": [
            {"table": "dim_users",
             "measures": ["total_orders", "total_distinct_products",
                          "total_order_items"]},
            {"table": "fct_user_segments",
             "join": {"left": 0, "column": "user_id"},
             "hidden": ["user_id", "first_order_date", "last_order_date",
                        "total_orders",
                        # total_items идентичен dim_users.total_order_items
                        # (diff=0 на всех 206 209 пользователях, ревью 14.12)
                        "total_items"]},
        ],
    },
    {
        "name": "3. Клиенты — история заказов",
        "avatars": [
            {"table": "fct_user_order_history",
             "measures": ["items_count", "reordered_items_count"]},
            # N:1-справочник: только измерения для фильтра/группировки.
            # Мер sum здесь нет: total_orders пользователя иначе умножился бы
            # на число его заказов (fanout агрегата, ревью P1 #2).
            {"table": "fct_user_segments",
             "join": {"left": 0, "column": "user_id"},
             "hidden": ["user_id", "src_batch_num", "total_orders", "total_items"]},
        ],
    },
    {
        "name": "3. Клиенты — когортное удержание",
        "avatars": [
            {"table": "fct_user_retention",
             "measures": ["orders_count"]},
            # cohort_size/active_users/retention_rate — измерения (зерно когорта×месяц)
        ],
    },
    {
        "name": "4. Market Basket Analysis",
        "avatars": [
            {"table": "fct_product_cooccurrence",
             "measures": ["co_occurrence_count"]},
        ],
    },
]

EMPTY_DATASET = {
    "avatar_relations": [],
    "component_errors": {"items": []},
    "obligatory_filters": [],
    "result_schema": [],
    "result_schema_aux": {"inter_dependencies": {"deps": []}},
    "source_avatars": [],
    "source_features": {},
    "sources": [],
    "load_preview_by_default": True,
    "rls": {},
}


class DataLensClient:
    """Минимальный клиент gateway RPC UI DataLens (cookie-сессия native auth)."""

    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.cookies = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self.cookies)
        )

    def post(self, path: str, body: dict, retry_auth: bool = True):
        # noinspection PyTypeChecker
        # PyCharm (Python 3.14 typeshed): ложное срабатывание bytes vs Buffer
        # на data= у urllib.request.Request — bytes корректен для Request.
        req = urllib.request.Request(
            self.base_url + path,
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with self.opener.open(req, timeout=120) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            if exc.code == 401 and retry_auth:
                # access-токен в cookie короткоживущий; UI обновляет его тем же RPC
                self.post("/gateway/auth/auth/refreshTokens", {}, retry_auth=False)
                return self.post(path, body, retry_auth=False)
            raise RuntimeError(f"{path} -> HTTP {exc.code}: {raw[:800]}") from exc

    def signin(self, login: str, password: str) -> None:
        self.post("/gateway/auth/auth/signin", {"login": login, "password": password})

    # --- us: workbook / entries ---

    def find_workbook(self, title: str) -> str | None:
        data = self.post("/gateway/root/us/getStructureItems", {
            "collectionId": None, "includePermissionsInfo": False,
            "orderField": "createdAt", "orderDirection": "desc",
            "onlyMy": False, "mode": "all", "pageSize": 200,
        })
        for item in data.get("items", []):
            if item.get("entity") == "workbook" and item.get("title") == title:
                return item["workbookId"]
        return None

    def create_workbook(self, title: str, description: str) -> str:
        data = self.post("/gateway/root/us/createWorkbook", {
            "title": title, "description": description, "collectionId": None,
        })
        return data["workbookId"]

    def workbook_entries(self, workbook_id: str, scope: str) -> dict[str, str]:
        """displayKey -> entryId; имя сущности = часть displayKey после '/'."""
        data = self.post("/gateway/root/us/getWorkbookEntries", {
            "workbookId": workbook_id, "pageSize": 200, "page": 0,
            "orderBy": {"field": "name", "direction": "asc"}, "scope": scope,
        })
        return {
            e["displayKey"].split("/", 1)[1]: e["entryId"]
            for e in data.get("entries", [])
        }

    # --- bi: connection / datasets ---

    def verify_connection(self, conn: dict) -> None:
        self.post("/gateway/root/bi/verifyConnectionParams", conn)

    def create_connection(self, conn: dict) -> str:
        data = self.post("/gateway/root/bi/createConnection", conn)
        return data["id"]

    def source_hashes(self, connection_id: str, workbook_id: str) -> dict[str, str]:
        data = self.post("/gateway/root/bi/getSources", {
            "connectionId": connection_id, "workbookId": workbook_id,
            "limit": 200, "offset": 0, "search_text": "",
        })
        return {
            s["parameters"]["schema_name"] + "." + s["parameters"]["table_name"]:
                s["parameter_hash"]
            for s in data.get("sources", [])
        }

    def validate_dataset(self, workbook_id: str, updates: list[dict]) -> dict:
        data = self.post("/gateway/root/bi/validateDataset", {
            "datasetId": "", "workbookId": workbook_id,
            "data": {"dataset": EMPTY_DATASET, "updates": updates},
        })
        if data.get("code") != "OK":
            errors = (data.get("details") or {}).get("data", {})
            raise RuntimeError(
                f"validateDataset: {data.get('code')} {data.get('message')}: "
                f"{json.dumps(errors.get('component_errors', errors), ensure_ascii=False)[:800]}"
            )
        return data["dataset"]

    def create_dataset(self, workbook_id: str, name: str, dataset: dict) -> str:
        data = self.post("/gateway/root/bi/createDataset", {
            "dataset": dataset, "workbook_id": workbook_id, "name": name,
        })
        return data["id"]

    def get_dataset(self, dataset_id: str, workbook_id: str) -> dict:
        data = self.post("/gateway/root/bi/getDatasetByVersion", {
            "datasetId": dataset_id, "workbookId": workbook_id,
        })
        return data["dataset"]


def build_updates(spec: dict, connection_id: str, hashes: dict[str, str]) -> tuple[list, dict]:
    """Скелет датасета -> updates для validateDataset + маппинг avatar_id -> spec."""
    updates: list[dict] = []
    source_ids: dict[str, str] = {}
    avatar_ids: list[str] = []
    avatar_spec: dict[str, dict] = {}

    for av in spec["avatars"]:
        table = av["table"]
        if table not in source_ids:
            sid = str(uuid.uuid4())
            source_ids[table] = sid
            key = "mart." + table
            if key not in hashes:
                raise RuntimeError(
                    f"таблица {key} не найдена в getSources — "
                    "витрины mart.* не собраны (dbt build) или нет прав?"
                )
            updates.append({"action": "add_source", "source": {
                "id": sid, "title": table, "group": ["mart"],
                "source_type": "PG_TABLE", "connection_id": connection_id,
                "parameters": {"schema_name": "mart", "table_name": table},
                "tab_title": None, "form": None, "disabled": False,
                "parameter_hash": hashes[key],
            }})
        aid = str(uuid.uuid4())
        avatar_ids.append(aid)
        avatar_spec[aid] = av
        updates.append({"action": "add_source_avatar", "source_avatar": {
            "id": aid, "is_root": "join" not in av,
            "title": av.get("title", "mart." + table), "source_id": source_ids[table],
        }})

    for i, av in enumerate(spec["avatars"]):
        join = av.get("join")
        if not join:
            continue
        col = join["column"]
        updates.append({"action": "add_avatar_relation", "avatar_relation": {
            "id": str(uuid.uuid4()),
            "left_avatar_id": avatar_ids[join["left"]],
            "right_avatar_id": avatar_ids[i],
            "join_type": "left",
            "conditions": [{
                "left": {"calc_mode": "direct", "source": col},
                "operator": "eq",
                "right": {"calc_mode": "direct", "source": col},
                "type": "binary",
            }],
            "managed_by": "user", "required": False, "virtual": False,
        }})
    return updates, avatar_spec


def apply_field_settings(dataset: dict, avatar_spec: dict[str, dict]) -> tuple[int, int]:
    """Проставляет MEASURE/sum и hidden по спецификации (после validate).

    Fail-fast: имя колонки из measures/hidden, не найденное в result_schema
    (опечатка или переименование в dbt), — ошибка, а не молчаливый пропуск.
    """
    seen_cols: dict[str, set] = {aid: set() for aid in avatar_spec}
    n_measures = n_hidden = 0
    for field in dataset["result_schema"]:
        av = avatar_spec.get(field["avatar_id"])
        if av is None:
            continue
        seen_cols[field["avatar_id"]].add(field["source"])
        if field["source"] in av.get("measures", []):
            field["type"] = "MEASURE"
            field["aggregation"] = "sum"
            n_measures += 1
        if field["source"] in av.get("hidden", []):
            field["hidden"] = True
            n_hidden += 1
    missing = []
    for aid, av in avatar_spec.items():
        for kind in ("measures", "hidden"):
            for col in av.get(kind, []):
                if col not in seen_cols[aid]:
                    missing.append(f"mart.{av['table']}.{col} ({kind})")
    if missing:
        raise RuntimeError(
            "колонки спецификации не найдены в result_schema: " + ", ".join(missing)
        )
    return n_measures, n_hidden


def provision(client: DataLensClient, args: argparse.Namespace) -> int:
    client.signin(args.admin_login, args.admin_password)
    print(f"[ok] вход: {args.admin_login} @ {client.base_url}")

    workbook_id = client.find_workbook(args.workbook_title)
    if workbook_id:
        print(f"[skip] workbook «{args.workbook_title}»: {workbook_id}")
    else:
        workbook_id = client.create_workbook(
            args.workbook_title,
            "Аналитические датасеты поверх витрин mart.* DWH Instacart",
        )
        print(f"[new] workbook «{args.workbook_title}»: {workbook_id}")

    conn_params = {
        "type": "postgres", "host": args.dwh_host, "port": args.dwh_port,
        "db_name": args.db_name, "username": args.db_user,
        "password": args.db_password, "ssl_enable": "off",
    }
    connections = client.workbook_entries(workbook_id, "connection")
    if args.connection_name in connections:
        connection_id = connections[args.connection_name]
        print(f"[skip] connection «{args.connection_name}»: {connection_id}")
    else:
        client.verify_connection({**conn_params, "raw_sql_level": "off"})
        print("[ok] check connection (verifyConnectionParams)")
        connection_id = client.create_connection({
            **conn_params, "name": args.connection_name,
            "workbook_id": workbook_id, "raw_sql_level": "off",
            "cache_ttl_sec": None,
        })
        print(f"[new] connection «{args.connection_name}»: {connection_id}")

    hashes = client.source_hashes(connection_id, workbook_id)
    datasets = client.workbook_entries(workbook_id, "dataset")
    created = 0
    for spec in DATASETS:
        name = spec["name"]
        if name in datasets:
            print(f"[skip] dataset «{name}»: {datasets[name]}")
            continue
        updates, avatar_spec = build_updates(spec, connection_id, hashes)
        dataset = client.validate_dataset(workbook_id, updates)
        n_measures, n_hidden = apply_field_settings(dataset, avatar_spec)
        dataset_id = client.create_dataset(workbook_id, name, dataset)
        created += 1
        print(f"[new] dataset «{name}»: {dataset_id} "
              f"(полей {len(dataset['result_schema'])}, мер {n_measures}, "
              f"скрыто {n_hidden}, связей {len(dataset['avatar_relations'])})")

    # Верификация: перечитываем датасеты и сверяем структуру
    print("\nИтог:")
    entries = client.workbook_entries(workbook_id, "dataset")
    for spec in DATASETS:
        ds_id = entries.get(spec["name"])
        if not ds_id:
            print(f"  [FAIL] «{spec['name']}» не найден после provisioning")
            return 1
        ds = client.get_dataset(ds_id, workbook_id)
        measures = sum(1 for f in ds["result_schema"] if f["type"] == "MEASURE")
        roots = sum(1 for a in ds["source_avatars"] if a["is_root"])
        print(f"  [ok] «{spec['name']}» {ds_id}: полей {len(ds['result_schema'])}, "
              f"мер {measures}, связей {len(ds['avatar_relations'])}, корней {roots}")
        if roots != 1:
            print(f"  [FAIL] «{spec['name']}»: ожидался 1 корень, получено {roots}")
            return 1
    print(f"\nГотово: создано {created}, пропущено {len(DATASETS) - created}.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--base-url",
                        default=os.environ.get("DATALENS_BASE_URL")
                        or f"http://localhost:{os.environ.get('UI_PORT') or '8088'}")
    parser.add_argument("--admin-login",
                        default=os.environ.get("DATALENS_ADMIN_LOGIN") or "admin")
    parser.add_argument("--admin-password",
                        default=os.environ.get("AUTH_ADMIN_PASSWORD") or "admin")
    parser.add_argument("--dwh-host", default="dwh-postgres")
    parser.add_argument("--dwh-port", type=int, default=5432)
    parser.add_argument("--db-name",
                        default=os.environ.get("INSTACART_DATASOURCE_DBNAME") or "instacart")
    parser.add_argument("--db-user", default="datalens_ro")
    parser.add_argument("--db-password",
                        default=os.environ.get("INSTACART_DATALENS_RO_PASSWORD")
                        or "datalens_ro_secret")
    parser.add_argument("--workbook-title", default="Instacart DWH")
    parser.add_argument("--connection-name", default="Instacart DWH (mart)")
    args = parser.parse_args()
    try:
        return provision(client=DataLensClient(args.base_url), args=args)
    except (RuntimeError, KeyError, ConnectionError, urllib.error.URLError) as exc:
        print(f"[error] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
