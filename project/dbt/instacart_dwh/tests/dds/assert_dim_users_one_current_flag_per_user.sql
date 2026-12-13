select
    user_id,
    count(*) as current_rows
from {{ ref('dim_users') }}
where current_flag = true
group by user_id
having count(*) > 1