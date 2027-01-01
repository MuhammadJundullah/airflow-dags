select
    id,
    owner_id,
    nullif(trim(`name`), '') as `name`,
    nullif(trim(`description`), '') as `description`
from {{ iceberg_input('dim_techstack') }}
