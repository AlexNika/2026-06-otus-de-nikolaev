{{ config(tags=['mart']) }}

-- Сегментация покрывает ровно текущий срез пользователей SCD2:
-- число строк совпадает с dim_users_current, и total_orders каждого
-- пользователя совпадает с пожизненным счётчиком в измерении.
select 1 as failed
where (select count(*) from {{ ref('fct_user_segments') }})
        <> (select count(*) from {{ ref('dim_users_current') }})
   or exists (
        select 1
        from {{ ref('fct_user_segments') }} s
        join {{ ref('dim_users_current') }} u
            on s.user_id = u.user_id
        where s.total_orders <> u.total_orders
   )