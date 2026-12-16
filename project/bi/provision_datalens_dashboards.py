#!/usr/bin/env python3
"""Идемпотентное provisioning чартов и дашборда DataLens (TODO 4.4).

Создаёт 21 чарт поверх 9 однокорневых датасетов (provision_datalens.py,
TODO 4.3) и один многовкладочный дашборд «Instacart DWH — Аналитика»
с 4 вкладками по бизнес-сценариям:

  1. Executive Overview — KPI-карточки, динамика заказов/корзины,
     тепловая карта «день недели × час» (pivot table с градиентом);
  2. Ассортимент и категории — департаменты, полки, топ-20 товаров,
     scatter «позиция в корзине vs reorder rate», товары первой необходимости;
  3. Клиенты и удержание — сегменты, профиль сегментов, купол корзины
     по номеру заказа (рост до №30–40, спад у частых покупателей),
     когортная матрица retention;
  4. Market Basket Analysis — топ пар по частоте и по lift,
     совместные покупки по департаментам.

Формат wizard-конфига (version 15) и dash-данных (schemeVersion 8)
воспроизводит то, что сохраняет UI v2.9.0 (проверено на эталонных
чарте/дашборде, созданных через UI и выгруженных через us/getEntry):

  * чарты: POST /api/charts/v1/charts (charts-engine, template=datalens);
    gateway-действие mix/__createWizardChart__ в v2.9.0 помечено WIP и
    не зарегистрировано в gateway — используется прямой endpoint UI-прокси;
  * дашборд: POST /gateway/root/mix/createDashboardV1;
  * меры — локальные quickFormula-копии полей датасета (новый guid +
    updates add_field + datasetsPartialFields), как это делает мастер UI;
    sum — только аддитивные счётчики; avg/max/count — локальные
    неаддитивные агрегаты (зерно витрин уникально, поэтому max/avg
    по пре-агрегированным rates корректны);
  * формульные меры (средний размер корзины, общий reorder rate) —
    calc_mode=formula с агрегатами SUM/SUM, а не среднее средних;
  * селекторы — group_control на полях датасетов; применяются ко всем
    чартам вкладки с одноимённым полем (aliases не нужны: guid полей =
    имена колонок во всех датасетах).

Зависимости: только стандартная библиотека Python 3.10+ (общий клиент
DataLensClient из provision_datalens.py).

Запуск (из project/, пароли через env, не через CLI — видны в ps):
  set -a; source .env; set +a
  python3 bi/provision_datalens_dashboards.py
  # другой хост/порт:
  DATALENS_BASE_URL=http://192.168.10.109:8088 python3 bi/provision_datalens_dashboards.py

Идемпотентность: чарты/дашборд ищутся по имени в workbook и пропускаются.
--recreate удаляет существующие сущности с именами из спецификации
(дашборд первым, затем чарты) и создаёт заново — для обновления после
правки спецификации.
"""

from __future__ import annotations

import argparse
import os
import random
import sys
import time
import urllib.error
import uuid
from typing import NoReturn

try:
    from provision_datalens import DataLensClient
except ImportError:  # запуск через python3 -m bi.provision_datalens_dashboards
    from bi.provision_datalens import DataLensClient

# --- Спецификации полей ------------------------------------------------------
# D(col) — измерение «как есть» из датасета;
# M(col, agg) — локальная копия-мера с агрегацией (sum/avg/max/count);
# F(formula, title) — формульная мера (calc_mode=formula).


# noinspection PyPep8Naming
def D(col: str, fmt: str | None = None, title: str | None = None) -> dict:
    spec: dict = {"kind": "dim", "col": col}
    if fmt:
        spec["format"] = fmt
    if title:
        spec["title"] = title
    return spec


# noinspection PyPep8Naming
def M(col: str, agg: str = "sum", formatting: dict | None = None,
      title: str | None = None) -> dict:
    spec: dict = {"kind": "measure", "col": col, "agg": agg}
    if formatting:
        spec["formatting"] = formatting
    if title:
        spec["title"] = title
    return spec


# noinspection PyPep8Naming
def F(formula: str, title: str) -> dict:
    return {"kind": "formula", "formula": formula, "title": title}


# --- Шаблоны визуализаций (placeholder'ы и settings как в UI v2.9.0) ---------

_AXIS_X = {
    "title": "off", "titleValue": "", "type": "linear", "grid": "on",
    "gridStep": "auto", "gridStepValue": 50, "hideLabels": "no",
    "labelsView": "auto", "holidays": "off",
    "axisLabelDateFormat": "DD.MM.YYYY", "axisLabelFormating": {},
    "axisFormatMode": "auto", "axisModeMap": {}, "axisVisibility": "show",
}
_AXIS_Y = {
    "scale": "auto", "scaleValue": "min-max", "title": "off", "titleValue": "",
    "type": "linear", "grid": "on", "gridStep": "auto", "gridStepValue": 50,
    "hideLabels": "no", "labelsView": "auto", "nulls": "connect",
    "axisLabelDateFormat": "DD.MM.YYYY", "axisLabelFormating": {},
    "axisFormatMode": "auto", "axisVisibility": "show",
}


def _ph(pid: str, ptype: str, title: str, required: bool = False,
        capacity: int | None = None, settings: dict | None = None) -> dict:
    ph: dict = {"id": pid, "type": ptype, "title": title, "iconProps": {},
                "items": [], "allowedTypes": {}, "allowedDataTypes": {}}
    if required:
        ph["required"] = True
    if capacity is not None:
        ph["capacity"] = capacity
    if settings is not None:
        ph["settings"] = settings
    return ph


def _vis_line_like(vid: str, name: str, icon: str, bar: bool = False) -> dict:
    """line/column/bar: у bar категория в y, мера в x (горизонтальные бары)."""
    cat = _ph("y" if bar else "x", "y" if bar else "x",
              "section_y" if bar else "section_x",
              required=not bar, capacity=2 if bar else 1, settings=dict(_AXIS_X))
    val = _ph("x" if bar else "y", "x" if bar else "y",
              "section_x" if bar else "section_y",
              required=True, settings=dict(_AXIS_Y))
    placeholders = [cat, val]
    if vid == "line":
        placeholders.append(_ph("y2", "y2", "section_y2", settings=dict(_AXIS_Y)))
    return {
        "id": vid, "type": "column" if bar else vid, "name": name,
        "iconProps": {"id": icon, "width": "24"},
        "allowFilters": True, "allowColors": True, "allowSort": True,
        "allowLabels": True, "availableLabelModes": ["absolute"],
        "placeholders": placeholders,
    }


VISUALIZATIONS: dict[str, dict] = {
    "line": _vis_line_like("line", "label_visualization-line", "visLines"),
    "column": _vis_line_like("column", "label_visualization-column", "visColumn"),
    "bar": _vis_line_like("bar", "label_visualization-bar", "visBar", bar=True),
    "scatter": {
        "id": "scatter", "type": "line", "name": "label_visualization-scatter",
        "iconProps": {"id": "visScatter", "width": "24"},
        "allowFilters": True, "allowColors": True, "allowSort": True,
        "allowShapes": True, "shapesCapacity": 1,
        "placeholders": [
            _ph("x", "x", "section_x", required=True, capacity=1,
                settings=dict(_AXIS_X)),
            _ph("y", "y", "section_y", required=True, capacity=1,
                settings=dict(_AXIS_Y)),
            _ph("points", "points", "section_points", capacity=1),
            _ph("size", "measures", "section_points_size", capacity=1),
        ],
    },
    "pie": {
        "id": "pie", "type": "pie", "name": "label_visualization-pie",
        "iconProps": {"id": "visPie", "width": "24"},
        "allowFilters": True, "allowLabels": True, "allowSort": True,
        "availableLabelModes": ["absolute", "percent"],
        "placeholders": [
            _ph("dimensions", "dimensions", "section_categories", capacity=1),
            _ph("colors", "colors", "section_color", capacity=1),
            _ph("measures", "measures", "section_measures", required=True,
                capacity=1),
        ],
    },
    "metric": {
        "id": "metric", "type": "metric", "name": "label_visualization-metric",
        "iconProps": {"id": "visMetric", "width": "24"},
        "allowFilters": True, "allowLabels": False, "allowSort": False,
        "placeholders": [
            _ph("measures", "measures", "section_measure", required=True,
                capacity=1),
            _ph("colors", "colors", "section_colors"),
        ],
    },
    "flatTable": {
        "id": "flatTable", "type": "table",
        "name": "label_visualization-flat-table",
        "iconProps": {"id": "visFlatTable", "width": "24"},
        "allowFilters": True, "allowColors": True, "allowSort": True,
        "placeholders": [
            _ph("flat-table-columns", "flat-table-columns", "section_columns",
                required=True, settings={"groupping": "on"}),
        ],
    },
    "pivotTable": {
        "id": "pivotTable", "type": "table",
        "name": "label_visualization-pivot-table",
        "iconProps": {"id": "visPivot", "width": "24"},
        "allowFilters": True, "allowColors": True, "allowSort": True,
        "placeholders": [
            _ph("pivot-table-columns", "pivot-table-columns", "section_columns"),
            _ph("rows", "rows", "section_rows"),
            _ph("measures", "measures", "section_measures"),
        ],
    },
}
VISUALIZATIONS["donut"] = {
    **VISUALIZATIONS["pie"],
    "id": "donut", "name": "label_visualization-donut",
    "iconProps": {"id": "visDonut", "width": "24"},
    # без highchartsId='pie' рендерер не включает per-point палитру
    # (проверено: donut без него одноцветный)
    "highchartsId": "pie", "hidden": False, "allowLayerFilters": False,
}

# --- Спецификации чартов -----------------------------------------------------
# vis — ключ VISUALIZATIONS; ph — placeholder'ы (порядок = порядок в шаблоне
# заполняется по id); colors/sort/filters — секции верхнего уровня shared;
# extra — extraSettings (limit в extra — пагинация таблиц, не Top-N графиков:
# топ-N для bar/column задаётся фильтрами/рангами, см. §8 docs/datalens.md).

DS_KPI = "1. Заказы — дневные KPI"
DS_HOURLY = "1. Заказы — почасовые паттерны"
DS_DEPT = "2. Категории — департаменты"
DS_AISLE = "2. Категории — полки"
DS_PROD = "2. Товары — популярность, реордеры, корзина"
DS_PROFILE = "3. Клиенты — профиль и сегменты"
DS_HISTORY = "3. Клиенты — история заказов"
DS_RETENTION = "3. Клиенты — когортное удержание"
DS_MBA = "4. Market Basket Analysis"

_BASKET_FORMULA = "SUM([total_items]) / SUM([orders_count])"
_REORDER_FORMULA = "SUM([total_reordered_items]) / SUM([total_items])"

CHARTS: list[dict] = [
    # --- Вкладка 1: Executive Overview ---
    {"name": "1. KPI — Всего заказов", "dataset": DS_KPI, "vis": "metric",
     "ph": {"measures": [M("orders_count")]},
     "extra": {"indicatorTitleMode": "manual", "title": "Всего заказов"},
     "desc": "Суммарное число заказов за всю историю (3 346 083)."},
    {"name": "1. KPI — Активные клиенты", "dataset": DS_PROFILE, "vis": "metric",
     "ph": {"measures": [M("user_id", "count")]},
     "extra": {"indicatorTitleMode": "manual", "title": "Активные клиенты"},
     "desc": "Число уникальных клиентов (206 209)."},
    {"name": "1. KPI — Позиции в корзинах", "dataset": DS_KPI, "vis": "metric",
     "ph": {"measures": [M("total_items", formatting={"precision": 0})]},
     "extra": {"indicatorTitleMode": "manual", "title": "Позиции в корзинах"},
     "desc": "Суммарное число позиций в корзинах (33 819 106)."},
    {"name": "1. KPI — Средний размер корзины", "dataset": DS_KPI, "vis": "metric",
     "ph": {"measures": [F(_BASKET_FORMULA, "Средний размер корзины")]},
     "extra": {"indicatorTitleMode": "manual", "title": "Средний размер корзины"},
     "desc": "Взвешенный средний размер корзины: SUM(items)/SUM(orders) ≈ 10.1."},
    {"name": "1. KPI — Общий Reorder Rate", "dataset": DS_KPI, "vis": "metric",
     "ph": {"measures": [F(_REORDER_FORMULA, "Общий Reorder Rate")]},
     "extra": {"indicatorTitleMode": "manual", "title": "Общий Reorder Rate"},
     "desc": "Взвешенная доля повторных покупок: SUM(reordered)/SUM(items) ≈ 0.59."},
    {"name": "1. Динамика заказов и размера корзины", "dataset": DS_KPI,
     "vis": "line",
     "ph": {"x": [D("order_date")], "y": [M("orders_count", title="Заказы")],
            "y2": [F(_BASKET_FORMULA, "Средний размер корзины")]},
     "extra": {"legendMode": "show", "limit": 5000},
     "desc": "Заказы по дням (левая ось) и средний размер корзины (правая ось)."},
    {"name": "1. Тепловая карта — заказы по дням недели и часам",
     "dataset": DS_HOURLY, "vis": "pivotTable",
     # order_dow первым полем строк + сортировка по нему = хронологический
     # порядок дней (dow_name сам по себе сортируется по алфавиту)
     "ph": {"rows": [D("order_dow", title="№ дня"),
                     D("dow_name", title="День недели")],
            "pivot-table-columns": [D("order_hour_of_day", title="Час")],
            "measures": [M("orders_count", title="Заказы")]},
     "sort": [("rows", 0, "ASC"), ("pivot-table-columns", 0, "ASC")],
     "colors_from": "measures", "gradient": True,
     "extra": {"totals": "off", "pivotFallback": "on"},
     "desc": "Пики заказов: вс/пн 10:00–16:00. Ось дней — сырой order_dow "
             "датасета Instacart (не календарный dow синтетических дат)."},
    # --- Вкладка 2: Ассортимент и категории ---
    {"name": "2. Заказы по департаментам", "dataset": DS_DEPT, "vis": "bar",
     "ph": {"y": [D("department_name", title="Департамент")],
            "x": [M("times_ordered", title="Покупки")]},
     "sort": [("x", 0, "DESC")],
     "extra": {"legendMode": "hide", "limit": 100},
     "desc": "Распределение покупок по 21 департаменту."},
    {"name": "2. Reorder Rate по департаментам", "dataset": DS_DEPT, "vis": "bar",
     "ph": {"y": [D("department_name", title="Департамент")],
            "x": [M("reorder_rate", "max", title="Reorder Rate")]},
     "sort": [("x", 0, "DESC")],
     "extra": {"legendMode": "hide", "limit": 100},
     "desc": "Доля повторных покупок по департаментам (max = значение витрины)."},
    {"name": "2. Топ-20 полок по заказам", "dataset": DS_AISLE, "vis": "bar",
     "ph": {"y": [D("aisle_name", title="Полка")],
            "x": [M("times_ordered", title="Покупки")]},
     "sort": [("x", 0, "DESC")],
     # extraSettings.limit не обрезает bar-чарты (это пагинация таблиц):
     # порог = 20-е место times_ordered на полном датасете (ровно 20 строк,
     # проверено SQL; на обоих стендах данные идентичны)
     "filters": [{"col": "times_ordered", "op": "GTE", "value": "393793"}],
     "extra": {"legendMode": "hide", "limit": 20},
     "desc": "Топ-20 полок (aisles) по числу покупок."},
    {"name": "2. Топ-20 популярных товаров", "dataset": DS_PROD, "vis": "bar",
     "ph": {"y": [D("product_name", title="Товар")],
            "x": [M("times_ordered", title="Покупки")]},
     "sort": [("x", 0, "DESC")],
     # rank-фильтр пушится в SQL: charts-engine не успевает обработать
     # 50k строк графика за 9.5 с (workerpool timeout) — отбираем топ-20 в БД
     "filters": [{"col": "popularity_rank", "op": "LTE", "value": "20"}],
     "extra": {"legendMode": "hide", "limit": 20},
     "desc": "Топ-20 товаров по числу покупок (лидер — бананы)."},
    {"name": "2. Топ-20 товаров по Reorder Rate", "dataset": DS_PROD, "vis": "bar",
     "ph": {"y": [D("product_name", title="Товар")],
            "x": [M("reorder_rate", "max", title="Reorder Rate")]},
     "sort": [("x", 0, "DESC")],
     # порог = 20-й reorder_rate среди товаров с >=1000 заказов (ровно 20
     # строк, проверено SQL); rank_by_reorder_rate не учитывает порог заказов
     "filters": [{"col": "total_orders_with_product", "op": "GTE",
                  "value": "1000"},
                 {"col": "reorder_rate", "op": "GTE", "value": "0.8281"}],
     "extra": {"legendMode": "hide", "limit": 20},
     "desc": "Топ-20 по доле повторных покупок среди товаров с ≥1000 заказов."},
    {"name": "2. Позиция в корзине vs Reorder Rate", "dataset": DS_PROD,
     "vis": "scatter",
     "ph": {"x": [D("avg_cart_position", title="Средняя позиция")],
            "y": [D("reorder_rate", title="Reorder Rate")],
            "points": [D("product_name", title="Товар")]},
     # топ-1000 по популярности: 50k точек не укладываются в лимит
     # charts-engine (9.5 с), а товары первой необходимости — популярные
     "filters": [{"col": "popularity_rank", "op": "LTE", "value": "1000"}],
     "extra": {"legendMode": "hide", "limit": 1000},
     "desc": "Топ-1000 популярных товаров: низкая позиция + высокий reorder."},
    {"name": "2. Топ-20 товаров первой необходимости", "dataset": DS_PROD,
     "vis": "flatTable",
     "ph": {"flat-table-columns": [D("product_name", title="Товар"),
                                   M("first_position_rate", "max",
                                     title="Доля первых позиций"),
                                   M("first_position_count",
                                     title="Первых позиций"),
                                   M("times_ordered",
                                     formatting={"precision": 0},
                                     title="Покупки")]},
     "sort": [("flat-table-columns", 1, "DESC")],
     # без порога покупок топ возглавляют товары с 1 заказом и rate=1.0
     "filters": [{"col": "times_ordered", "op": "GTE", "value": "1000"}],
     "extra": {"pagination": "on", "limit": 20, "totals": "off"},
     "desc": "Топ-20 по доле добавлений первым в корзину среди товаров "
             "с ≥1000 покупок (first_position_rate)."},
    # --- Вкладка 3: Клиенты и удержание ---
    {"name": "3. Клиенты по сегментам", "dataset": DS_PROFILE, "vis": "donut",
     # измерение — в placeholder 'colors' (top-level colors пустой, как в UI);
     # иначе срез не получает цвета палитры по значениям
     "ph": {"dimensions": [], "colors": [D("user_segment", title="Сегмент")],
            "measures": [M("user_id", "count", title="Клиенты")]},
     "extra": {"legendMode": "show", "limit": 100},
     "desc": "Распределение 206 209 клиентов по 4 поведенческим сегментам."},
    {"name": "3. Профиль сегментов", "dataset": DS_PROFILE, "vis": "flatTable",
     "ph": {"flat-table-columns": [D("user_segment", title="Сегмент"),
                                   M("user_id", "count", title="Клиенты"),
                                   M("total_orders", title="Заказы"),
                                   M("total_order_items", title="Позиции"),
                                   # взвешенно SUM/SUM, а не AVG(avg_basket_size)
                                   # (среднее средних по клиентам завышает на ~0.25)
                                   F("SUM([total_order_items]) / SUM([total_orders])",
                                     "Средняя корзина")]},
     "sort": [("flat-table-columns", 1, "DESC")],
     "extra": {"pagination": "on", "limit": 100, "totals": "off"},
     "desc": "Сегменты: клиенты, заказы, позиции, взвешенная средняя корзина."},
    {"name": "3. Размер корзины по номеру заказа", "dataset": DS_HISTORY,
     "vis": "line",
     "ph": {"x": [D("order_number", title="Номер заказа")],
            "y": [M("items_count", "avg", title="Средняя корзина")]},
     "extra": {"legendMode": "hide", "limit": 500},
     "desc": "Купол: рост с ~10.1 (заказ №1) до пика ~10.4 (№30–40), затем "
             "спад до ~8.9 (№100) — частые покупатели ходят чаще, но с меньшей "
             "корзиной."},
    {"name": "3. Когортное удержание", "dataset": DS_RETENTION, "vis": "pivotTable",
     "ph": {"rows": [D("cohort_month", fmt="DD.MM.YYYY", title="Когорта")],
            "pivot-table-columns": [D("months_since_first", title="Месяц")],
            "measures": [M("retention_rate", "max",
                           formatting={"precision": 3}, title="Retention")]},
     "sort": [("rows", 0, "ASC"), ("pivot-table-columns", 0, "ASC")],
     "colors_from": "measures", "gradient": True,
     "extra": {"totals": "off", "pivotFallback": "on"},
     "desc": "Retention близок к 1.0 — артефакт синтетических дат (см. сноску)."},
    # --- Вкладка 4: Market Basket Analysis ---
    {"name": "4. Топ-100 пар по частоте", "dataset": DS_MBA, "vis": "flatTable",
     "ph": {"flat-table-columns": [D("product_name_a", title="Товар A"),
                                   D("product_name_b", title="Товар B"),
                                   M("co_occurrence_count", title="Совместные покупки"),
                                   M("support", "max",
                                     formatting={"precision": 4}, title="Support"),
                                   M("confidence_a_to_b", "max",
                                     title="Confidence A→B"),
                                   M("lift", "max", title="Lift")]},
     "sort": [("flat-table-columns", 2, "DESC")],
     # без rank-фильтра: честный топ-100 внутри выбранного департамента
     # (flatTable с пагинацией обрабатывает 600k строк штатно, проверено)
     "extra": {"pagination": "on", "limit": 100, "totals": "off"},
     "desc": "Топ-100 пар товаров, покупаемых вместе (по co_occurrence_count)."},
    {"name": "4. Топ-50 пар по lift", "dataset": DS_MBA, "vis": "flatTable",
     "ph": {"flat-table-columns": [D("product_name_a", title="Товар A"),
                                   D("product_name_b", title="Товар B"),
                                   M("co_occurrence_count", title="Совместные покупки"),
                                   M("support", "max",
                                     formatting={"precision": 4}, title="Support"),
                                   M("confidence_a_to_b", "max",
                                     title="Confidence A→B"),
                                   M("lift", "max", title="Lift")]},
     "sort": [("flat-table-columns", 5, "DESC")],
     "filters": [{"col": "support", "op": "GTE", "value": "0.001"}],
     "extra": {"pagination": "on", "limit": 50, "totals": "off"},
     "desc": "Топ-50 связок по lift (support ≥ 0.001 — отсечение редких пар)."},
    {"name": "4. Совместные покупки по департаментам", "dataset": DS_MBA,
     "vis": "column",
     "ph": {"x": [D("department_name_a", title="Департамент A")],
            "y": [M("co_occurrence_count", title="Совместные покупки")]},
     "sort": [("y", 0, "DESC")],
     "extra": {"legendMode": "hide", "limit": 100},
     "desc": "Объём совместных покупок по департаменту первого товара."},
]

# --- Спецификация дашборда: 4 вкладки ----------------------------------------
# Сетка dashkit: 36 колонок, rowHeight ~18 px (gravity-ui/dashkit defaults).
# Селекторы: (заголовок, датасет, поле, elementType, multiselectable/isRange).
# Поля с одинаковыми именами в разных датасетах фильтруются одним селектором
# (guid полей = имена колонок, aliases не нужны).

TABS: list[dict] = [
    {
        "title": "1. Executive Overview",
        "selectors": [
            ("Период (дата заказа)", DS_KPI, "order_date", "date", True),
            ("Тип дня", DS_KPI, "is_weekend", "select", False),
        ],
        "widgets": [
            # (имя чарта, x, y, w, h) — x/w в 36-колоночной сетке
            ("1. KPI — Всего заказов", 0, 2, 7, 6),
            ("1. KPI — Активные клиенты", 7, 2, 7, 6),
            ("1. KPI — Позиции в корзинах", 14, 2, 9, 6),
            ("1. KPI — Средний размер корзины", 23, 2, 7, 6),
            ("1. KPI — Общий Reorder Rate", 30, 2, 6, 6),
            ("1. Динамика заказов и размера корзины", 0, 8, 36, 18),
            ("1. Тепловая карта — заказы по дням недели и часам", 0, 26, 36, 20),
        ],
        # heatmap строится по сырому order_dow датасета (другая ось дней,
        # чем календарный is_weekend/order_date синтетических дат) — селекторы
        # вкладки к нему не применяются (connections kind=ignore)
        "ignores": ["1. Тепловая карта — заказы по дням недели и часам"],
        "texts": [
            (0, 46, 36, 4,
             "Селекторы «Период» и «Тип дня» применяются к чартам на синтетической "
             "оси order_date (KPI и линия динамики). Тепловая карта построена по "
             "сырому order_dow датасета Instacart (другая ось дней недели) и на "
             "селекторы не реагирует; «Активные клиенты» считается по всей истории "
             "(в датасете профиля нет дат). Поэтому суммы KPI и ячеек heatmap при "
             "фильтрах не обязаны совпадать."),
        ],
    },
    {
        "title": "2. Ассортимент и категории",
        "selectors": [
            ("Департамент", DS_DEPT, "department_name", "select", True),
        ],
        "widgets": [
            ("2. Заказы по департаментам", 0, 2, 18, 18),
            ("2. Reorder Rate по департаментам", 18, 2, 18, 18),
            ("2. Топ-20 полок по заказам", 0, 20, 18, 18),
            ("2. Топ-20 популярных товаров", 18, 20, 18, 18),
            ("2. Топ-20 товаров по Reorder Rate", 0, 38, 18, 18),
            ("2. Позиция в корзине vs Reorder Rate", 18, 38, 18, 18),
            ("2. Топ-20 товаров первой необходимости", 0, 56, 36, 18),
        ],
        "texts": [
            (0, 74, 36, 4,
             "Топы по Reorder Rate и «первой необходимости» ограничены товарами "
             "с ≥1000 заказов (защита от товаров с 1 покупкой и rate=1.0). "
             "Топы товаров и scatter отбираются по глобальному popularity_rank "
             "(≤20 / ≤1000) и при фильтре по департаменту показывают пересечение с ним."),
        ],
    },
    {
        "title": "3. Клиенты и удержание",
        "selectors": [
            ("Сегмент клиента", DS_PROFILE, "user_segment", "select", True),
        ],
        "widgets": [
            ("3. Клиенты по сегментам", 0, 2, 12, 18),
            ("3. Профиль сегментов", 12, 2, 24, 18),
            ("3. Размер корзины по номеру заказа", 0, 20, 36, 18),
            ("3. Когортное удержание", 0, 38, 36, 24),
        ],
        "texts": [
            (0, 62, 36, 4,
             "⚠️ Даты заказов синтетически восстановлены в staging.stg_orders "
             "вычитанием days_since_prior_order из якорной даты 2026-01-15. "
             "Когортный retention близок к 1.0 — ожидаемая особенность "
             "датасета Instacart, а не бизнес-вывод. Recency = 0 у всех "
             "клиентов по той же причине."),
        ],
    },
    {
        "title": "4. Market Basket Analysis",
        "selectors": [
            ("Департамент товара A", DS_MBA, "department_name_a", "select", True),
        ],
        "widgets": [
            ("4. Топ-100 пар по частоте", 0, 2, 36, 22),
            ("4. Топ-50 пар по lift", 0, 24, 36, 22),
            ("4. Совместные покупки по департаментам", 0, 46, 36, 18),
        ],
        "texts": [
            (0, 64, 36, 4,
             "Пары отобраны с co_occurrence_count ≥ 50 (var cooccurrence_min_support). "
             "Топ по lift дополнительно ограничен support ≥ 0.001 "
             "(≈3.3 тыс. корзин) — отсечение статистически редких связок. "
             "Пары упорядочены (product_id_a < product_id_b): селектор фильтрует "
             "по департаменту товара A, междепартаментные пары видны только со стороны A."),
        ],
    },
]

DASH_NAME = "Instacart DWH — Аналитика"
DASH_DESCRIPTION = (
    "4 вкладки: Executive Overview, Ассортимент и категории, "
    "Клиенты и удержание, Market Basket Analysis. Поверх витрин mart.* "
    "DWH Instacart (полные данные 33.8M позиций)."
)


# --- Построение wizard-конфига -----------------------------------------------


class ChartBuilder:
    """Собирает shared-конфиг чарта из спецификации и полей датасета."""

    def __init__(self, dataset: dict, dataset_name: str):
        self.dataset = dataset
        self.dataset_id = dataset["id"]
        self.dataset_name = dataset_name
        # видимые поля: source -> поле (первое нескрытое вхождение)
        self.fields: dict[str, dict] = {}
        for f in dataset["result_schema"]:
            if not f.get("hidden") and f["source"] not in self.fields:
                self.fields[f["source"]] = f
        self.updates: list[dict] = []
        self.partial: list[dict] = [
            {"guid": f["guid"], "title": f["title"], "calc_mode": f["calc_mode"]}
            for f in dataset["result_schema"]
        ]
        self._n = 0

    def _fail(self, msg: str) -> NoReturn:
        raise RuntimeError(f"датасет «{self.dataset_name}»: {msg}")

    def _base(self, col: str) -> dict:
        field = self.fields.get(col)
        if field is None:
            self._fail(f"колонка {col} не найдена среди видимых полей")
        return {**field}

    def dim(self, col: str, fmt: str | None = None,
            title: str | None = None) -> dict:
        item = self._base(col)
        self._n += 1
        item.update({"datasetId": self.dataset_id,
                     "datasetName": self.dataset_name,
                     "id": f"dimension-{self._n}"})
        if fmt:
            item["format"] = fmt
        if title:
            item["title"] = title
            # заголовки таблиц/осей берут fakeTitle (как у мер)
            item["fakeTitle"] = title
        return item

    def measure(self, col: str, agg: str,
                formatting: dict | None = None,
                title: str | None = None) -> dict:
        item = self._base(col)
        guid = str(uuid.uuid4())
        auto = agg != "sum"
        dtype = {"count": "integer", "avg": "float"}.get(agg, item["data_type"])
        item.update({
            "guid": guid, "title": f"title-{guid}", "aggregation": agg,
            "type": "MEASURE", "data_type": dtype, "cast": dtype,
            "initial_data_type": dtype if auto else item["initial_data_type"],
            "autoaggregated": auto, "has_auto_aggregation": auto,
            "local": True, "quickFormula": True, "transformed": True,
            "originalTitle": col, "fakeTitle": title or col,
            "datasetId": self.dataset_id,
            "id": f"inserted-{int(time.time() * 1000)}-{self._n}",
        })
        if formatting:
            item["formatting"] = formatting
        self._n += 1
        self._register_local(item)
        return item

    def formula(self, formula: str, title: str) -> dict:
        root = next(a for a in self.dataset["source_avatars"] if a["is_root"])
        guid = str(uuid.uuid4())
        item = {
            "guid": guid, "title": title, "calc_mode": "formula",
            "formula": formula, "guid_formula": "", "source": "",
            "avatar_id": root["id"], "datasetId": self.dataset_id,
            "type": "MEASURE", "aggregation": "none",
            "data_type": "float", "cast": "float", "initial_data_type": "float",
            "autoaggregated": True, "has_auto_aggregation": True,
            "valid": True, "virtual": False, "managed_by": "user",
            "lock_aggregation": False, "aggregation_locked": False,
            "hidden": False, "description": "", "ui_settings": "",
            "local": True, "quickFormula": True, "transformed": True,
            "id": f"inserted-{int(time.time() * 1000)}-{self._n}",
        }
        self._n += 1
        self._register_local(item)
        return item

    def _register_local(self, item: dict) -> None:
        upd = {k: v for k, v in item.items()
               if k not in ("id", "datasetName", "transformed",
                            "originalTitle", "fakeTitle")}
        self.updates.append({"action": "add_field", "field": upd,
                             "debug_info": "merged-update"})
        self.partial.append({"guid": item["guid"], "title": item["title"],
                             "calc_mode": item["calc_mode"]})

    def build_field(self, spec: dict) -> dict:
        if spec["kind"] == "dim":
            return self.dim(spec["col"], spec.get("format"), spec.get("title"))
        if spec["kind"] == "measure":
            return self.measure(spec["col"], spec["agg"], spec.get("formatting"),
                                spec.get("title"))
        return self.formula(spec["formula"], spec["title"])


def build_shared(spec: dict, dataset: dict, dataset_name: str) -> dict:
    """Собирает shared-конфиг (version 15) по спецификации чарта."""
    cb = ChartBuilder(dataset, dataset_name)
    vis = {**VISUALIZATIONS[spec["vis"]],
           "placeholders": [dict(p) for p in
                            VISUALIZATIONS[spec["vis"]]["placeholders"]]}

    built: dict[str, list[dict]] = {}
    for ph in vis["placeholders"]:
        specs = spec.get("ph", {}).get(ph["id"], [])
        items = [cb.build_field(s) for s in specs]
        ph["items"] = items
        built[ph["id"]] = items

    # pie/donut: settings placeholder'ов как в UI-эталоне (axisModeMap),
    # иначе рендерер не мапит палитру по значениям измерения
    if spec["vis"] in ("pie", "donut"):
        for ph in vis["placeholders"]:
            if ph["id"] == "colors":
                ph["settings"] = {"axisModeMap": {i["guid"]: "discrete"
                                                  for i in ph["items"]}}
                ph["required"] = False
            elif ph["id"] == "measures":
                ph["settings"] = {"axisModeMap": {i["guid"]: "continuous"
                                                  for i in ph["items"]}}
                ph["allowedFinalTypes"] = {}
            elif ph["id"] == "dimensions":
                ph["settings"] = {}
                ph["required"] = False
                ph["allowedFinalTypes"] = {}

    colors: list[dict] = []
    if spec.get("colors_from"):
        colors = list(built[spec["colors_from"]])
    for s in spec.get("colors", []):
        colors.append(cb.build_field(s))

    sort: list[dict] = []
    for ph_id, idx, direction in spec.get("sort", []):
        item = dict(built[ph_id][idx])
        item["direction"] = direction
        sort.append(item)

    filters: list[dict] = []
    for f in spec.get("filters", []):
        item = cb.dim(f["col"])
        item["filter"] = {"operation": {"code": f["op"]}, "value": f["value"]}
        filters.append(item)

    colors_config: dict = {}
    if spec.get("gradient") and colors:
        colors_config = {
            "colorMode": "gradient", "gradientMode": "2-point",
            "gradientPalette": "blue", "fieldGuid": colors[0]["guid"],
            "nullMode": "ignore", "reversed": False,
        }

    return {
        "colors": colors,
        "colorsConfig": colors_config,
        "datasetsIds": [cb.dataset_id],
        "datasetsPartialFields": [cb.partial],
        "extraSettings": spec.get("extra", {}),
        "filters": filters,
        "geopointsConfig": {},
        "hierarchies": [],
        "labels": [],
        "links": [],
        "segments": [],
        "shapes": [],
        "shapesConfig": {},
        "sort": sort,
        "tooltips": [],
        "type": "datalens",
        "updates": cb.updates,
        "version": "15",
        "visualization": vis,
        "convert": False,
    }


# --- Построение данных дашборда ----------------------------------------------


def _short_id(prefix: str, n: int) -> str:
    return f"{prefix}{n}"


def _visible_field(ds: dict, source: str) -> dict:
    """Видимое поле датасета по имени колонки; fail-fast вместо StopIteration."""
    for f in ds["result_schema"]:
        if f["source"] == source and not f.get("hidden"):
            return f
    raise RuntimeError(
        f"датасет {ds['id']}: поле {source} не найдено среди видимых полей")


def build_dash_data(chart_ids: dict[str, str], datasets: dict[str, dict]) -> dict:
    """Собирает data дашборда (schemeVersion добавляет createDashboardV1)."""
    vis_by_name = {c["name"]: c["vis"] for c in CHARTS}
    tabs = []
    for t_idx, tab in enumerate(TABS):
        tab_id = _short_id("tab", t_idx + 1)
        items: list[dict] = []
        layout: list[dict] = []

        # группа селекторов (group_control, как в UI)
        group = []
        selector_ids: list[str] = []
        for s_idx, (title, ds_name, field, elem, multi) in enumerate(tab["selectors"]):
            ds = datasets[ds_name]
            fld = _visible_field(ds, field)
            source: dict = {
                "required": False, "showHint": False, "showTitle": True,
                "datasetId": ds["id"], "datasetFieldId": fld["guid"],
                "datasetFieldType": fld["type"], "fieldType": fld["data_type"],
                "elementType": elem,
            }
            if elem == "select":
                source["multiselectable"] = multi
            elif elem == "date":
                source["isRange"] = multi
            group.append({
                "id": _short_id(f"sel{t_idx + 1}_", s_idx + 1),
                "title": title, "width": "", "namespace": "default",
                "sourceType": "dataset", "source": source,
                # ключ defaults = id поля обязателен: GroupControl берёт из
                # него имя параметра (Object.keys(defaults)[0]); пустой {}
                # ломает применение селектора к чартам (проверено на стенде)
                "defaults": {fld["guid"]: ""},
                "impactType": "currentTab", "impactTabsIds": [tab_id],
                "placementMode": "auto",
            })
            selector_ids.append(_short_id(f"sel{t_idx + 1}_", s_idx + 1))
        sel_id = _short_id("grp", t_idx + 1)
        items.append({
            "id": sel_id, "type": "group_control", "namespace": "default",
            "data": {"group": group, "autoHeight": False, "buttonApply": False,
                     "buttonReset": False, "showGroupName": False,
                     "updateControlsOnChange": False},
        })
        layout.append({"i": sel_id, "x": 0, "y": 0, "w": 36, "h": 2})

        # виджеты-чарты
        widget_tab_ids: dict[str, str] = {}
        for w_idx, (chart_name, x, y, w, h) in enumerate(tab["widgets"]):
            wid = _short_id(f"w{t_idx + 1}_", w_idx + 1)
            wtab = _short_id(f"wt{t_idx + 1}_", w_idx + 1)
            widget_tab_ids[chart_name] = wtab
            items.append({
                "id": wid, "type": "widget", "namespace": "default",
                "data": {
                    # у KPI-карточек заголовок виджета дублирует титул меры
                    "hideTitle": vis_by_name[chart_name] == "metric",
                    "tabs": [{
                        "id": wtab,
                        "title": chart_name, "chartId": chart_ids[chart_name],
                        "isDefault": True, "params": {}, "autoHeight": False,
                        "description": "", "hint": "", "enableHint": False,
                        "enableDescription": False,
                        "background": {"color": "like-chart-bg"},
                    }],
                },
            })
            layout.append({"i": wid, "x": x, "y": y, "w": w, "h": h})

        # текстовые сноски
        for x_idx, (x, y, w, h, text) in enumerate(tab["texts"]):
            tid = _short_id(f"txt{t_idx + 1}_", x_idx + 1)
            items.append({"id": tid, "type": "text", "namespace": "default",
                          "data": {"text": text}})
            layout.append({"i": tid, "x": x, "y": y, "w": w, "h": h})

        # ignore-связи: виджет не реагирует на селекторы вкладки.
        # Серверная валидация (sdk/dash.ts) и dashkit (getMapItemsIgnores)
        # требуют id ТАБА виджета и id ВНУТРЕННЕГО селектора группы
        # (from = widget tab, to = group inner control, kind = ignore)
        connections = [
            {"from": widget_tab_ids[name], "to": sel, "kind": "ignore"}
            for name in tab.get("ignores", [])
            for sel in selector_ids
        ]

        tabs.append({"id": tab_id, "title": tab["title"], "items": items,
                     "layout": layout, "connections": connections,
                     "aliases": {}})

    return {
        "salt": str(random.random()),
        "counter": 1,
        "tabs": tabs,
        "settings": {
            "hideTabs": False, "expandTOC": False, "globalParams": {},
            "loadPriority": "charts", "hideDashTitle": False,
            "silentLoading": False, "autoupdateInterval": None,
            "dependentSelectors": True, "loadOnlyVisibleCharts": True,
            "maxConcurrentRequests": None,
        },
    }


# --- Provisioning ------------------------------------------------------------


def delete_entry(client: DataLensClient, entry_id: str, scope: str) -> None:
    # приватное us/_deleteUSEntry не зарегистрировано в gateway v2.9.0 —
    # используются публичные mix-действия (те же, что в UI)
    if scope == "dash":
        client.post("/gateway/root/mix/deleteDashboard", {"dashboardId": entry_id})
    else:
        client.post("/gateway/root/mix/deleteWizardChart", {"chartId": entry_id})


def provision(client: DataLensClient, args: argparse.Namespace) -> int:
    client.signin(args.admin_login, args.admin_password)
    print(f"[ok] вход: {args.admin_login} @ {client.base_url}")

    workbook_id = client.find_workbook(args.workbook_title)
    if not workbook_id:
        print(f"[error] workbook «{args.workbook_title}» не найден — "
              "сначала выполните bi/provision_datalens.py", file=sys.stderr)
        return 1

    datasets: dict[str, dict] = {}
    for name, ds_id in client.workbook_entries(workbook_id, "dataset").items():
        ds = client.get_dataset(ds_id, workbook_id)
        ds["id"] = ds_id
        datasets[name] = ds
    missing = [n for n in ({c["dataset"] for c in CHARTS}
                           | {s[1] for t in TABS for s in t["selectors"]})
               if n not in datasets]
    if missing:
        print(f"[error] датасеты не найдены: {missing} — "
              "сначала выполните bi/provision_datalens.py", file=sys.stderr)
        return 1
    print(f"[ok] датасеты: {len(datasets)}")

    widgets = client.workbook_entries(workbook_id, "widget")
    dashes = client.workbook_entries(workbook_id, "dash")

    if args.recreate:
        if DASH_NAME in dashes:
            delete_entry(client, dashes[DASH_NAME], "dash")
            print(f"[del] дашборд «{DASH_NAME}»")
        for spec in CHARTS:
            if spec["name"] in widgets:
                delete_entry(client, widgets[spec["name"]], "widget")
                print(f"[del] чарт «{spec['name']}»")
        widgets = client.workbook_entries(workbook_id, "widget")
        dashes = client.workbook_entries(workbook_id, "dash")

    created = 0
    for spec in CHARTS:
        name = spec["name"]
        if name in widgets:
            print(f"[skip] чарт «{name}»: {widgets[name]}")
            continue
        shared = build_shared(spec, datasets[spec["dataset"]], spec["dataset"])
        resp = client.post("/api/charts/v1/charts", {
            "template": "datalens", "data": shared,
            "workbookId": workbook_id, "name": name,
            "annotation": {"description": spec.get("desc", "")},
        })
        widgets[name] = resp["entryId"]
        created += 1
        print(f"[new] чарт «{name}»: {resp['entryId']} ({spec['vis']})")

    chart_ids = {spec["name"]: widgets[spec["name"]] for spec in CHARTS}
    if DASH_NAME in dashes:
        dash_id = dashes[DASH_NAME]
        print(f"[skip] дашборд «{DASH_NAME}»: {dash_id}")
    else:
        data = build_dash_data(chart_ids, datasets)
        resp = client.post("/gateway/root/mix/createDashboardV1", {
            "entry": {"workbookId": workbook_id, "name": DASH_NAME,
                      "data": data, "meta": None,
                      "annotation": {"description": DASH_DESCRIPTION}},
        })
        dash_id = resp["entry"]["entryId"]
        print(f"[new] дашборд «{DASH_NAME}»: {dash_id}")

    # Верификация: перечитываем дашборд и сверяем состав
    print("\nИтог:")
    dash = client.post("/gateway/root/us/getEntry", {
        "entryId": dash_id, "workbookId": workbook_id, "includeData": True,
    })
    tabs = dash["data"]["tabs"]
    if len(tabs) != len(TABS):
        print(f"  [FAIL] вкладок {len(tabs)}, ожидалось {len(TABS)}")
        return 1
    # Длины равны по guard'у выше — strict=True страхует от расхождения.
    for tab, spec in zip(tabs, TABS, strict=True):
        n_widgets = sum(1 for i in tab["items"] if i["type"] == "widget")
        n_sel = sum(len(i["data"]["group"]) for i in tab["items"]
                    if i["type"] == "group_control")
        ok = n_widgets == len(spec["widgets"]) and n_sel == len(spec["selectors"])
        print(f"  [{'ok' if ok else 'FAIL'}] «{tab['title']}»: "
              f"виджетов {n_widgets}, селекторов {n_sel}, "
              f"элементов layout {len(tab['layout'])}")
        if not ok:
            return 1
    print(f"\nГотово: чартов создано {created}, пропущено {len(CHARTS) - created}. "
          f"Дашборд: {client.base_url}/{dash_id}")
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
    parser.add_argument("--workbook-title", default="Instacart DWH")
    parser.add_argument("--recreate", action="store_true",
                        help="удалить существующие чарты/дашборд из спецификации "
                             "и создать заново")
    args = parser.parse_args()
    try:
        return provision(client=DataLensClient(args.base_url), args=args)
    except (RuntimeError, KeyError, ConnectionError, urllib.error.URLError) as exc:
        print(f"[error] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
