{{ config(
    materialized='incremental',
    unique_key='user_sk',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook=[
        "{{ ensure_index('idx_dim_users_user_id', this, 'user_id') }}",
        "{{ ensure_index('idx_dim_users_current_flag', this, 'current_flag') }}",
        "{{ ensure_index('idx_dim_users_user_current', this, 'user_id, current_flag') }}",
        "ANALYZE {{ this }}"
    ]
) }}

{% set batch_num = var('batch_num', -1) | int %}

{% if is_incremental() %}

with affected_users as (

    select distinct user_id
    from {{ ref('stg_orders') }}
    where src_batch_num = {{ batch_num }}

),

scoped_orders as (

    select o.order_id, o.user_id, o.order_date, o.src_batch_num
    from {{ ref('stg_orders') }} o
    inner join affected_users a
        on a.user_id = o.user_id

),

order_agg as (

    select
        user_id,
        min(order_date)                       as first_order_date,
        max(order_date)                       as last_order_date,
        max(src_batch_num)                    as src_batch_num,
        count(*)                              as total_orders
    from scoped_orders
    group by user_id

),

item_agg as (

    select
        so.user_id,
        count(*)                              as total_order_items
    from scoped_orders so
    inner join {{ ref('stg_order_products') }} op
        on op.order_id = so.order_id
    group by so.user_id

),

product_agg as (

    select
        user_id,
        count(*)                              as total_distinct_products
    from (
        select distinct so.user_id, op.product_id
        from scoped_orders so
        inner join {{ ref('stg_order_products') }} op
            on op.order_id = so.order_id
    ) distinct_pairs
    group by user_id

),

user_orders as (

    select
        o.user_id,
        o.first_order_date,
        o.last_order_date,
        o.src_batch_num,
        o.total_orders,
        coalesce(p.total_distinct_products, 0) as total_distinct_products,
        coalesce(i.total_order_items, 0)       as total_order_items
    from order_agg o
    left join item_agg i
        on i.user_id = o.user_id
    left join product_agg p
        on p.user_id = o.user_id

),

existing_current as (

    select
        user_sk,
        user_id,
        valid_from,
        valid_to,
        current_flag,
        first_order_date,
        last_order_date,
        total_orders,
        total_distinct_products,
        total_order_items,
        src_batch_num
    from {{ this }}
    where current_flag = true

),

compare as (

    select
        n.user_id,

        n.first_order_date                  as new_first_order_date,
        n.last_order_date                   as new_last_order_date,
        n.src_batch_num                     as new_src_batch_num,
        n.total_orders                      as new_total_orders,
        n.total_distinct_products           as new_total_distinct_products,
        n.total_order_items                 as new_total_order_items,

        e.user_sk                           as existing_user_sk,
        e.valid_from                        as existing_valid_from,
        e.first_order_date                  as existing_first_order_date,
        e.last_order_date                   as existing_last_order_date,
        e.total_orders                      as existing_total_orders,
        e.total_distinct_products           as existing_total_distinct_products,
        e.total_order_items                 as existing_total_order_items,
        e.src_batch_num                     as existing_src_batch_num,

        case
            when e.user_id is null then true
            when e.first_order_date is distinct from n.first_order_date
              or e.last_order_date is distinct from n.last_order_date
              or e.total_orders is distinct from n.total_orders
              or e.total_distinct_products is distinct from n.total_distinct_products
              or e.total_order_items is distinct from n.total_order_items
            then true
            else false
        end as is_changed,

        case
            when e.user_id is null then n.first_order_date
            when n.last_order_date > e.valid_from then n.last_order_date
            else e.valid_from
        end as new_valid_from

    from user_orders n
    left join existing_current e
        on n.user_id = e.user_id

),

closed_rows as (

    select
        c.existing_user_sk                          as user_sk,
        c.user_id,
        c.existing_valid_from                       as valid_from,
        c.new_valid_from                            as valid_to,
        false                                       as current_flag,
        c.existing_first_order_date                 as first_order_date,
        c.existing_last_order_date                  as last_order_date,
        c.existing_total_orders                     as total_orders,
        c.existing_total_distinct_products          as total_distinct_products,
        c.existing_total_order_items                as total_order_items,
        c.existing_src_batch_num                    as src_batch_num
    from compare c
    where c.existing_user_sk is not null
      and c.is_changed
      and c.new_last_order_date > c.existing_valid_from

),

current_rows as (

    select
        md5(c.user_id::text || '|' || c.new_valid_from::text) as user_sk,
        c.user_id,
        c.new_valid_from                            as valid_from,
        null::date                                  as valid_to,
        true                                        as current_flag,
        c.new_first_order_date                      as first_order_date,
        c.new_last_order_date                       as last_order_date,
        c.new_total_orders                          as total_orders,
        c.new_total_distinct_products               as total_distinct_products,
        c.new_total_order_items                     as total_order_items,
        c.new_src_batch_num                         as src_batch_num
    from compare c
    where c.existing_user_sk is null
       or c.is_changed

)

select * from closed_rows
union all
select * from current_rows

{% else %}

with scoped_orders as (

    select order_id, user_id, order_date, src_batch_num
    from {{ ref('stg_orders') }}

),

order_agg as (

    select
        user_id,
        min(order_date)                       as first_order_date,
        max(order_date)                       as last_order_date,
        max(src_batch_num)                    as src_batch_num,
        count(*)                              as total_orders
    from scoped_orders
    group by user_id

),

item_agg as (

    select
        so.user_id,
        count(*)                              as total_order_items
    from scoped_orders so
    inner join {{ ref('stg_order_products') }} op
        on op.order_id = so.order_id
    group by so.user_id

),

product_agg as (

    select
        user_id,
        count(*)                              as total_distinct_products
    from (
        select distinct so.user_id, op.product_id
        from scoped_orders so
        inner join {{ ref('stg_order_products') }} op
            on op.order_id = so.order_id
    ) distinct_pairs
    group by user_id

),

user_orders as (

    select
        o.user_id,
        o.first_order_date,
        o.last_order_date,
        o.src_batch_num,
        o.total_orders,
        coalesce(p.total_distinct_products, 0) as total_distinct_products,
        coalesce(i.total_order_items, 0)       as total_order_items
    from order_agg o
    left join item_agg i
        on i.user_id = o.user_id
    left join product_agg p
        on p.user_id = o.user_id

)

select
    md5(user_id::text || '|' || first_order_date::text) as user_sk,
    user_id,
    first_order_date                          as valid_from,
    null::date                                as valid_to,
    true                                      as current_flag,
    first_order_date,
    last_order_date,
    total_orders,
    total_distinct_products,
    total_order_items,
    src_batch_num
from user_orders

{% endif %}