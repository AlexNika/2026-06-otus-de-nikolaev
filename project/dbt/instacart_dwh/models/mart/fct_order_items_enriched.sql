-- marts/fct_order_items_enriched.sql
{{ config(
    materialized='incremental',
    unique_key='order_product_sk',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_order_items_enriched_order_id', this, 'order_id') }}",
        "{{ ensure_index('idx_fct_order_items_enriched_product_id', this, 'product_id') }}",
        "{{ ensure_index('idx_fct_order_items_enriched_batch_num', this, 'src_batch_num') }}",
        "ANALYZE {{ this }}"
    ]
) }}

SELECT op.order_product_sk,
       op.order_id,
       o.user_id, -- из fct_orders через join (в dds.fct_order_items user_id нет)
       op.product_id,
       p.aisle_id,
       p.department_id,
       op.add_to_cart_order,
       op.reordered,
       o.order_date,
       o.order_dow,
       o.order_hour_of_day,
       o.order_number,
       op.src_batch_num
FROM {{ ref('fct_order_items') }} op
         JOIN {{ ref('fct_orders') }} o
              ON op.order_id = o.order_id
         JOIN {{ ref('dim_products') }} p
              ON op.product_id = p.product_id
{% if is_incremental() %}
WHERE op.src_batch_num = {{ var('batch_num', -1) | int }}
{% endif %}
