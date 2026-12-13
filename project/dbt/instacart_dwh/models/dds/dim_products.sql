{{ config(
    materialized='table',
    post_hook=[
        "{{ ensure_index('idx_dim_products_product_id', this, 'product_id') }}",
        "{{ ensure_index('idx_dim_products_aisle_id', this, 'aisle_id') }}",
        "{{ ensure_index('idx_dim_products_department_id', this, 'department_id') }}",
        "ANALYZE {{ this }}"
    ]
) }}

with products as (

    select
        product_id,
        product_name,
        aisle_id,
        department_id
    from {{ ref('stg_products') }}

),

aisles as (

    select
        aisle_id,
        aisle
    from {{ ref('stg_aisles') }}

),

departments as (

    select
        department_id,
        department
    from {{ ref('stg_departments') }}

)

select
    p.product_id,
    p.product_name,
    p.aisle_id,
    a.aisle            as aisle_name,
    p.department_id,
    d.department       as department_name
from products p
left join aisles a
    on p.aisle_id = a.aisle_id
left join departments d
    on p.department_id = d.department_id