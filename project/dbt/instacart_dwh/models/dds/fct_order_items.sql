{{ config(
    materialized='incremental',
    unique_key='order_product_sk',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_order_items_order_id', this, 'order_id') }}",
        "{{ ensure_index('idx_fct_order_items_product_id', this, 'product_id') }}",
        "{{ ensure_index('idx_fct_order_items_batch_num', this, 'src_batch_num') }}",
        "ANALYZE {{ this }}"
    ]
) }}

select
    order_product_sk,
    order_id,
    product_id,
    add_to_cart_order,
    reordered,
    src_batch_num,
    src_source
from {{ ref('stg_order_products') }}

{% if is_incremental() %}
where src_batch_num = {{ var('batch_num', -1) | int }}
{% endif %}