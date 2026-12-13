select
    "date",
    month
from {{ ref('dim_date') }}
where month not between 1 and 12