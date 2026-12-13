-- marts/fct_user_retention.sql
{{ config(
    materialized='materialized_view',
    on_configuration_change='apply',
    indexes=[{'columns': ['cohort_month', 'months_since_first'], 'unique': True}]
) }}

WITH user_cohorts AS (
    SELECT
        user_id,
        date_trunc('month', MIN(order_date)) AS cohort_month
    FROM {{ ref('fct_orders') }}
    GROUP BY user_id
),

order_months AS (
    SELECT
        c.cohort_month,
        (
            (EXTRACT(YEAR FROM date_trunc('month', o.order_date)) - EXTRACT(YEAR FROM c.cohort_month)) * 12
            + (EXTRACT(MONTH FROM date_trunc('month', o.order_date)) - EXTRACT(MONTH FROM c.cohort_month))
        )::int AS months_since_first,
        o.user_id,
        o.order_id
    FROM {{ ref('fct_orders') }} o
    JOIN user_cohorts c
        ON o.user_id = c.user_id
),

agg AS (
    SELECT
        cohort_month,
        months_since_first,
        COUNT(DISTINCT user_id) AS active_users,
        COUNT(*)                AS orders_count
    FROM order_months
    GROUP BY cohort_month, months_since_first
),

cohort_sizes AS (
    SELECT cohort_month,
           COUNT(*) AS cohort_size
    FROM user_cohorts
    GROUP BY cohort_month
)

SELECT
    a.cohort_month,
    a.months_since_first,
    a.active_users,
    a.orders_count,
    s.cohort_size,
    ROUND(a.active_users::numeric / NULLIF(s.cohort_size, 0), 4) AS retention_rate
FROM agg a
JOIN cohort_sizes s
    ON a.cohort_month = s.cohort_month
