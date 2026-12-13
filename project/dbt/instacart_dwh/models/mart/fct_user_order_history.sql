-- marts/fct_user_order_history.sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_fct_user_order_history_user_id', this, 'user_id') }}",
        "{{ ensure_index('idx_fct_user_order_history_order_id', this, 'order_id') }}",
        "ANALYZE {{ this }}"
    ]
) }}

-- Предагрегация позиций по order_id до join с заказами (см. комментарий
-- в fct_orders_enriched): батч-фильтр в WHERE агрегации использует
-- idx_fct_order_items_batch_num, join 1:1 без искажения кардинальностей.
WITH items_agg AS (
    SELECT
        order_id,
        COUNT(*)                                   AS items_count,
        SUM(CASE WHEN reordered THEN 1 ELSE 0 END) AS reordered_items_count
    FROM {{ ref('fct_order_items') }}
    {% if is_incremental() %}
    WHERE src_batch_num = {{ var('batch_num', -1) | int }}
    {% endif %}
    GROUP BY order_id
),

order_agg AS (
    SELECT
        o.order_id,
        o.user_id,
        o.order_number,
        o.order_date,
        o.order_dow,
        o.order_hour_of_day,
        o.days_since_prior_order,
        o.src_batch_num,
        COALESCE(a.items_count, 0)           AS items_count,
        COALESCE(a.reordered_items_count, 0) AS reordered_items_count
    FROM {{ ref('fct_orders') }} o
            LEFT JOIN items_agg a
                ON a.order_id = o.order_id
    {% if is_incremental() %}
    WHERE o.src_batch_num = {{ var('batch_num', -1) | int }}
    {% endif %}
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