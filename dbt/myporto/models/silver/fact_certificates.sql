select
    id,
    owner_id,
    nullif(trim(`name`), '') as `name`,
    nullif(trim(`date`), '') as `date`,
    lower(nullif(trim(status), '')) as status
from {{ iceberg_input('fact_certificates') }}
