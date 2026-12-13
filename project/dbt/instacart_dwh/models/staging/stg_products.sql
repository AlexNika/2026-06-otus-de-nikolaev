{{ config(materialized='view') }}

with source as (

    select
        product_id,
        product_name,
        aisle_id,
        department_id
    from {{ source('raw', 'products') }}

),

cleaned as (

    select
        product_id::bigint                       as product_id,
        nullif(trim(product_name), '')::text     as product_name,
        aisle_id::integer                        as aisle_id,
        department_id::integer                   as department_id
    from source

)

select
    product_id,
    product_name,
    aisle_id,
    department_id
from cleaned