{{ config(materialized='view') }}

with source as (

    select
        order_id,
        user_id,
        eval_set,
        order_number,
        order_dow,
        order_hour_of_day,
        days_since_prior_order,
        _batch_num
    from {{ source('raw', 'orders') }}
    where lower(eval_set) in ('prior', 'train')

),

cleaned as (

    select
        order_id::bigint                 as order_id,
        user_id::bigint                  as user_id,
        order_number::integer            as order_number,
        order_dow::smallint              as order_dow,
        order_hour_of_day::smallint      as order_hour_of_day,
        days_since_prior_order::integer  as days_since_prior_order,
        lower(eval_set)::text            as eval_set,
        _batch_num::integer              as src_batch_num
    from source

),

anchored as (

    select
        order_id,
        user_id,
        order_number,
        order_dow,
        order_hour_of_day,
        days_since_prior_order,
        eval_set,
        src_batch_num,
        coalesce(
            sum(coalesce(days_since_prior_order, 0)) over (
                partition by user_id
                order by order_number desc
                rows between unbounded preceding and 1 preceding
            ),
            0
        ) as days_before_anchor
    from cleaned

)

select
    order_id,
    user_id,
    order_number,
    order_dow,
    order_hour_of_day,
    days_since_prior_order,
    eval_set,
    src_batch_num,
    date '{{ var("order_anchor_date", "2026-01-15") }}'
        - days_before_anchor::integer  as order_date
from anchored
