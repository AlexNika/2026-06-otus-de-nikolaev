-- marts/dim_products_current.sql
{{ config(
    materialized='view',
    alias='dim_products'
) }}

SELECT product_id,
       product_name,
       aisle_id,
       aisle_name,
       department_id,
       department_name
FROM {{ ref('dim_products') }}