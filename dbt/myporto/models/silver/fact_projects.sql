select
    id,
    owner_id,
    nullif(trim(`judul`), '') as `judul`,
    nullif(trim(`category`), '') as `category`,
    lower(nullif(trim(status), '')) as status,
    {{ featured_column() }}
from {{ iceberg_input('fact_projects') }}
