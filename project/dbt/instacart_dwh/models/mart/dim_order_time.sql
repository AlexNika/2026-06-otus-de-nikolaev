-- marts/dim_order_time.sql
{{ config(materialized='view') }}

WITH dow_hour AS (
    SELECT d.day_of_week,
           h.hour
    FROM (SELECT DISTINCT day_of_week FROM {{ ref('dim_date') }}) d
             CROSS JOIN generate_series(0, 23) AS h(hour)
    )
SELECT day_of_week::integer        AS dow,
    hour::integer               AS hour,
    CASE
        WHEN day_of_week IN (0, 6) THEN true
        ELSE false
END
AS is_weekend,
    CASE
        WHEN hour BETWEEN 5 AND 11 THEN 'morning'
        WHEN hour BETWEEN 12 AND 17 THEN 'day'
        WHEN hour BETWEEN 18 AND 22 THEN 'evening'
        ELSE 'night'
END
AS day_part,
    TO_CHAR(make_time(hour, 0, 0), 'HH24:MI') AS hour_label,
    CASE day_of_week
        WHEN 0 THEN 'Sunday'
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        WHEN 6 THEN 'Saturday'
END
AS dow_name
FROM dow_hour