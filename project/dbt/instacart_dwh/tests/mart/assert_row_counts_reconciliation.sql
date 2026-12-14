{{ config(tags=['mart']) }}

-- Reconciliation числа строк по слоям raw -> staging -> dds -> mart (TODO 2.3):
-- трансформации не должны терять и дублировать строки. Цепочки orders и
-- order_products проверяются независимо. При batch_num >= 0 сверка побатчевая
-- (инкрементальный срез; сканы по idx_raw_*_batch / idx_*_batch_num),
-- batch_num = -1 — сверка целых слоёв.
-- Тег mart обязателен: тест кросс-слойный (ref на staging/dds/mart + source raw),
-- поэтому исключается из селекторов transform/dds DAG-ов (--exclude tag:mart)
-- и выполняется только в marts-DAG после сборки витрин.
{% set batch_num = var('batch_num', -1) | int %}
{% if batch_num >= 0 %}
    {% set raw_filter = 'where _batch_num = ' ~ batch_num %}
    {% set src_filter = 'where src_batch_num = ' ~ batch_num %}
{% else %}
    {% set raw_filter = '' %}
    {% set src_filter = '' %}
{% endif %}

with chains as (

    select
        'orders' as entity,
        (select count(*) from {{ source('raw', 'orders') }} {{ raw_filter }})     as raw_rows,
        (select count(*) from {{ ref('stg_orders') }} {{ src_filter }})           as staging_rows,
        (select count(*) from {{ ref('fct_orders') }} {{ src_filter }})           as dds_rows,
        (select count(*) from {{ ref('fct_orders_enriched') }} {{ src_filter }})  as mart_rows

    union all

    select
        'order_products' as entity,
        (select count(*) from {{ source('raw', 'order_products') }} {{ raw_filter }})     as raw_rows,
        (select count(*) from {{ ref('stg_order_products') }} {{ src_filter }})           as staging_rows,
        (select count(*) from {{ ref('fct_order_items') }} {{ src_filter }})              as dds_rows,
        (select count(*) from {{ ref('fct_order_items_enriched') }} {{ src_filter }})     as mart_rows

)

select *
from chains
where raw_rows <> staging_rows
   or staging_rows <> dds_rows
   or dds_rows <> mart_rows