select
    id,
    experiences_id,
    nullif(trim(`description`), '') as `description`
from {{ iceberg_input('dim_jobdesk') }}
