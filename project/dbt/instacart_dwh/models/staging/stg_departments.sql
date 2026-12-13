{{ config(materialized='view') }}

with source as (

    select
        department_id,
        department
    from {{ source('raw', 'departments') }}

),

cleaned as (

    select
        department_id::integer                as department_id,
        nullif(trim(department), '')::text    as department
    from source

)

select
    department_id,
    department
from cleaned