select
    id,
    owner_id,
    nullif(trim(`about`), '') as `about`,
    nullif(trim(`what_i_do`), '') as `what_i_do`,
    nullif(trim(`role`), '') as `role`
from {{ iceberg_input('dim_about') }}
