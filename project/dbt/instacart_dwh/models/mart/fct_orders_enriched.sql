-- marts/fct_orders_enriched.sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_orders_enriched_user_id', this, 'user_id') }}",
        "{{ ensure_index('idx_fct_orders_enriched_order_date', this, 'order_date') }}",
        "{{ ensure_index('idx_fct_orders_enriched_order_id', this, 'order_id') }}"
    ]
) }}

SELECT o.order_id,
       o.user_id,
       o.order_date,
       o.order_dow,
       o.order_hour_of_day,
       o.days_since_prior_order,
       o.order_number,
       o.src_source,
       o.src_batch_num,
       COUNT(op.product_id)                          AS items_count,
       SUM(CASE WHEN op.reordered THEN 1 ELSE 0 END) AS reordered_items_count,
       ROUND(
               AVG(CASE WHEN op.reordered THEN 1 ELSE 0 END),
               4
       )                                             AS reorder_rate,
       COUNT(DISTINCT op.product_id)                 AS distinct_products_count
FROM {{ ref('fct_orders') }} o
         LEFT JOIN {{ ref('fct_order_items') }} op
              ON o.order_id = op.order_id
{% if is_incremental() %}
             -- батч-предикат в ON (не в WHERE): сохраняем семантику LEFT JOIN
             -- и даём планировщику использовать idx_fct_order_items_batch_num
             AND op.src_batch_num = {{ var('batch_num', -1) | int }}
WHERE o.src_batch_num = {{ var('batch_num', -1) | int }}
{% endif %}
GROUP BY o.order_id, o.user_id, o.order_date, o.order_dow,
         o.order_hour_of_day, o.days_since_prior_order,
         o.order_number, o.src_source, o.src_batch_num
