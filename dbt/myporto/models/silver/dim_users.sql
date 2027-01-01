select
    id,
    nullif(trim(`username`), '') as `username`,
    nullif(trim(`name`), '') as `name`
from {{ iceberg_input('dim_users') }}
