select
    id,
    owner_id,
    nullif(trim(title), '') as title,
    nullif(trim(category), '') as category,
    nullif(trim(summary), '') as summary,
    content,
    nullif(trim(photo), '') as photo,
    published_at,
    to_date(created_at, 'dd/MM/yyyy') as created_at,
    to_date(updated_at, 'dd/MM/yyyy') as updated_at
from {{ iceberg_input('fact_blog_posts') }}
