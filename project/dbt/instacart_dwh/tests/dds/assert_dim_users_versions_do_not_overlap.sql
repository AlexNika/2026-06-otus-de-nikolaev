with versions as (
    select
        user_id,
        valid_from,
        coalesce(valid_to, date '9999-12-31') as valid_to_eff,
        lead(valid_from) over (partition by user_id order by valid_from) as next_valid_from
    from {{ ref('dim_users') }}
)
select user_id, valid_from, valid_to_eff, next_valid_from
from versions
where next_valid_from is not null
  and valid_to_eff > next_valid_from
