{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_orders_user_id', this, 'user_id') }}",
        "{{ ensure_index('idx_fct_orders_order_date', this, 'order_date') }}",
        "{{ ensure_index('idx_fct_orders_batch_num', this, 'src_batch_num') }}",
        "ANALYZE {{ this }}"
    ]
) }}

select
    order_id,
    user_id,
    order_date,
    order_dow,
    order_hour_of_day,
    days_since_prior_order,
    order_number,
    eval_set                  as src_source,
    src_batch_num
from {{ ref('stg_orders') }}

{% if is_incremental() %}
where src_batch_num = {{ var('batch_num', -1) | int }}
{% endif %}