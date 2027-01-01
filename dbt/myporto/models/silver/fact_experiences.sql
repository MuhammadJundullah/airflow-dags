select
    id,
    owner_id,
    nullif(trim(`company_name`), '') as `company_name`,
    nullif(trim(`position`), '') as `position`,
    nullif(trim(`duration`), '') as `duration`,
    nullif(trim(`type`), '') as `type`
from {{ iceberg_input('fact_experiences') }}
