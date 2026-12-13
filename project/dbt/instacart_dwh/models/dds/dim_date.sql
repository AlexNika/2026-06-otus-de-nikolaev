{{ config(
    materialized='table',
    post_hook=[
        "{{ ensure_index('idx_dim_date_date', this, 'date') }}",
        "ANALYZE {{ this }}"
    ]
) }}

{% set padding_days = var('dim_date_padding_days', 365) | int %}
{% set effective_padding_days = padding_days if padding_days >= 0 else 0 %}

with bounds as (

    select
        min(order_date) as min_date,
        max(order_date) as max_date
    from {{ ref('stg_orders') }}

),

calendar as (

    select
        d::date as "date"
    from bounds
    cross join lateral generate_series(
        bounds.min_date - {{ effective_padding_days }} * interval '1 day',
        bounds.max_date + {{ effective_padding_days }} * interval '1 day',
        interval '1 day'
    ) as d

)

select
    "date",
    extract(dow from "date")::smallint      as day_of_week,
    extract(month from "date")::smallint    as month,
    extract(year from "date")::integer      as year,
    case
        when extract(dow from "date") in (0, 6) then true
        else false
    end as is_weekend
from calendar