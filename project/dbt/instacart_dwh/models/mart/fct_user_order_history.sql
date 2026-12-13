-- marts/fct_user_order_history.sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_user_order_history_user_id', this, 'user_id') }}",
        "{{ ensure_index('idx_fct_user_order_history_order_id', this, 'order_id') }}"
    ]
) }}

WITH order_agg AS (
    SELECT
        o.order_id,
        o.user_id,
        o.order_number,
        o.order_date,
        o.order_dow,
        o.order_hour_of_day,
        o.days_since_prior_order,
        o.src_batch_num,
        COUNT(op.order_product_sk)                    AS items_count,
        SUM(CASE WHEN op.reordered THEN 1 ELSE 0 END) AS reordered_items_count
    FROM {{ ref('fct_orders') }} o
            LEFT JOIN {{ ref('fct_order_items') }} op
                ON op.order_id = o.order_id
    {% if is_incremental() %}
               -- батч-предикат в ON (не в WHERE): сохраняем семантику LEFT JOIN
               -- и даём планировщику использовать idx_fct_order_items_batch_num
               AND op.src_batch_num = {{ var('batch_num', -1) | int }}
    WHERE o.src_batch_num = {{ var('batch_num', -1) | int }}
    {% endif %}
    GROUP BY
        o.order_id, o.user_id, o.order_number, o.order_date,
        o.order_dow, o.order_hour_of_day, o.days_since_prior_order,
        o.src_batch_num
)

SELECT
    user_id,
    order_id,
    order_number,
    order_date,
    order_dow,
    order_hour_of_day,
    days_since_prior_order,
    src_batch_num,
    items_count,
    reordered_items_count,

    -- нарастающие итоги
    ROW_NUMBER() OVER (
        PARTITION BY user_id ORDER BY order_number
    ) AS cumulative_orders,

    SUM(items_count) OVER (
        PARTITION BY user_id ORDER BY order_number
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_items,

    SUM(reordered_items_count) OVER (
        PARTITION BY user_id ORDER BY order_number
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_reordered_items,

    -- средний размер корзины нарастающим итогом
    ROUND(
        SUM(items_count) OVER (
            PARTITION BY user_id ORDER BY order_number
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )::numeric
        / NULLIF(ROW_NUMBER() OVER (
              PARTITION BY user_id ORDER BY order_number
          ), 0),
        2
    ) AS running_avg_items_per_order

FROM order_agg
