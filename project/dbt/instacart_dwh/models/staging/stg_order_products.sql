{{ config(materialized='view') }}

with source as (

    select
        order_id,
        product_id,
        add_to_cart_order,
        reordered,
        _source,
        _batch_num
    from {{ source('raw', 'order_products') }}

),

cleaned as (

    select
        order_id::bigint             as order_id,
        product_id::bigint           as product_id,
        add_to_cart_order::integer   as add_to_cart_order,
        (reordered = 1)              as reordered,
        lower(_source)               as src_source,
        _batch_num::integer          as src_batch_num
    from source

)

select
    order_id,
    product_id,
    add_to_cart_order,
    reordered,
    src_source,
    src_batch_num,
    (order_id::text || ':' || product_id::text) as order_product_sk
from cleaned