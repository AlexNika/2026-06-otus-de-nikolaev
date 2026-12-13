select
    user_sk,
    user_id,
    valid_from,
    valid_to
from {{ ref('dim_users') }}
where valid_to is not null
  and valid_from > valid_to