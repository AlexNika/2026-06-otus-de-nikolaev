-- marts/dim_aisles.sql
{{ config(materialized='view') }}

SELECT
    aisle_id::integer          AS aisle_id,
    aisle::text                AS aisle_name
FROM {{ ref('stg_aisles') }}
