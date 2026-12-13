select
    "date",
    day_of_week
from {{ ref('dim_date') }}
where day_of_week not between 0 and 6