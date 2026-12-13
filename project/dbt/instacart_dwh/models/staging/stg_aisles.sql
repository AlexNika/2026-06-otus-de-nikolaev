{{ config(materialized='view') }}

with source as (

    select
        aisle_id,
        aisle
    from {{ source('raw', 'aisles') }}

),

cleaned as (

    select
        aisle_id::integer               as aisle_id,
        nullif(trim(aisle), '')::text   as aisle
    from source

)

select
    aisle_id,
    aisle
from cleaned