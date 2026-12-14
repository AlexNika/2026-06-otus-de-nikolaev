# Профили данных (ydata-profiling)

HTML-отчёты профилирования слоёв DWH — эталонные карточки данных: [../data_cards.md](../data_cards.md).
Генерируются скриптом `data/profile_data.py` (окружение `.venv-profiling`, Python 3.10–3.13).

Перегенерация (из `project/`, стек поднят, данные загружены):

```bash
.venv-profiling/Scripts/python.exe -m data.profile_data            # все 7 отчётов (Windows/Rigel)
.venv-profiling/Scripts/python.exe -m data.profile_data --groups reference
.venv-profiling/bin/python -m data.profile_data                    # Linux/MS-01 (venv — тем же requirements-profiling.txt)
```

| Отчёт | Источник | Режим | Всего строк | В профиле | Размер | Сгенерирован (UTC) |
|---|---|---|---|---|---|---|
| [aisles.html](aisles.html) | `raw.aisles` | full | 134 | 134 | 0.81 MB | 2026-12-14 12:37 |
| [batch_00_order_products.html](batch_00_order_products.html) | `raw.order_products` | minimal, сэмпл 200 000 (seed=0.42) | 1 140 194 | 200 000 | 0.54 MB | 2026-12-14 12:37 |
| [batch_00_orders.html](batch_00_orders.html) | `raw.orders` | minimal | 112 180 | 112 180 | 0.61 MB | 2026-12-14 12:37 |
| [departments.html](departments.html) | `raw.departments` | full | 21 | 21 | 0.64 MB | 2026-12-14 12:37 |
| [mart_fct_orders_enriched.html](mart_fct_orders_enriched.html) | `mart.fct_orders_enriched` | minimal, сэмпл 200 000 (seed=0.42) | 3 346 083 | 200 000 | 0.86 MB | 2026-12-14 12:37 |
| [mart_fct_user_segments.html](mart_fct_user_segments.html) | `mart.fct_user_segments` | minimal, сэмпл 200 000 (seed=0.42) | 206 209 | 200 000 | 1.01 MB | 2026-12-14 12:37 |
| [products.html](products.html) | `raw.products` | full | 49 688 | 49 688 | 0.90 MB | 2026-12-14 12:37 |

Технические колонки lineage (`_batch_num`, `_file_name`, `_load_dt`, `src_batch_num`)
исключены из профилей; `_source` (prior/train) сохранён.
