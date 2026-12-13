-- marts/dim_departments.sql
{{ config(materialized='view') }}

SELECT department_id::integer    AS department_id,
       department::text          AS department_name
FROM {{ ref('stg_departments') }}
