select
    id,
    owner_id,
    nullif(trim(`name`), '') as `name`,
    nullif(trim(`school`), '') as `school`,
    nullif(trim(`major`), '') as `major`,
    nullif(trim(`date`), '') as `date`
from {{ iceberg_input('fact_educations') }}
