-- marts/fct_orders_enriched.sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_orders_enriched_user_id', this, 'user_id') }}",
        "{{ ensure_index('idx_fct_orders_enriched_order_date', this, 'order_date') }}",
        "{{ ensure_index('idx_fct_orders_enriched_order_id', this, 'order_id') }}",
        "{{ ensure_index('idx_fct_orders_enriched_batch_num', this, 'src_batch_num') }}",
        "ANALYZE {{ this }}"
    ]
) }}

-- Предагрегация позиций по order_id ДО join с заказами: в incremental-режиме
-- батч-фильтр стоит в WHERE агрегации (idx_fct_order_items_batch_num), а join
-- идёт 1:1 по order_id между двумя батч-ограниченными наборами. Прежний
-- предикат op.src_batch_num в ON не использовал batch-индекс (план шёл по
-- idx_fct_order_items_order_id + Filter) и искажал оценку строк в 10 раз
-- из-за предположения независимости order_id и src_batch_num (ревью 13.12).
WITH items_agg AS (
    SELECT
        order_id,
        COUNT(*)                                   AS items_count,
        SUM(CASE WHEN reordered THEN 1 ELSE 0 END) AS reordered_items_count,
        -- по инварианту order_product_sk пара (order_id, product_id) уникальна,
        -- поэтому distinct = items_count; COUNT(DISTINCT) оставлен для честной
        -- семантики колонки (Sort order_id, product_id стоит ~1.3 с/батч)
        COUNT(DISTINCT product_id)                 AS distinct_products_count
    FROM {{ ref('fct_order_items') }}
    {% if is_incremental() %}
    WHERE src_batch_num = {{ var('batch_num', -1) | int }}
    {% endif %}
    GROUP BY order_id
)

SELECT o.order_id,
       o.user_id,
       o.order_date,
       o.order_dow,
       o.order_hour_of_day,
       o.days_since_prior_order,
       o.order_number,
       o.src_source,
       o.src_batch_num,
       COALESCE(a.items_count, 0)             AS items_count,
       COALESCE(a.reordered_items_count, 0)   AS reordered_items_count,
       ROUND(
           a.reordered_items_count::numeric / NULLIF(a.items_count, 0),
           4
       )                                      AS reorder_rate,
       COALESCE(a.distinct_products_count, 0) AS distinct_products_count
FROM {{ ref('fct_orders') }} o
         LEFT JOIN items_agg a
              ON o.order_id = a.order_id
{% if is_incremental() %}
WHERE o.src_batch_num = {{ var('batch_num', -1) | int }}
{% endif %}