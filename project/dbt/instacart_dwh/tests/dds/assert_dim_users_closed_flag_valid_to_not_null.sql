select
    user_sk,
    user_id,
    valid_from,
    valid_to,
    current_flag
from {{ ref('dim_users') }}
where current_flag = false
  and valid_to is null