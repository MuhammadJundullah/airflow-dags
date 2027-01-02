-- Aggregate each fact independently so joins cannot multiply counts.
{% set counts = {
    'blog_posts': 'fact_blog_posts',
    'certificates': 'fact_certificates',
    'educations': 'fact_educations',
    'experiences': 'fact_experiences',
    'technologies': 'dim_techstack',
    'about_rows': 'dim_about'
} %}
with projects as (
    select owner_id, count(*) as total,
           count(*) filter (where status = 'published') as published,
           count(*) filter (where featured) as featured
    from {{ iceberg_input('fact_projects') }}
    group by owner_id
),
{% for label, relation in counts.items() %}
{{ label }} as (
    select owner_id, count(*) as total
    from {{ iceberg_input(relation) }}
    group by owner_id
),
{% endfor %}
jobs as (
    select e.owner_id, count(*) as total
    from {{ iceberg_input('dim_jobdesk') }} j
    join {{ iceberg_input('fact_experiences') }} e on e.id = j.experiences_id
    group by e.owner_id
)
select
    u.id as owner_id,
    u.username,
    coalesce(p.total, 0) as projects,
    coalesce(p.published, 0) as published_projects,
    coalesce(p.featured, 0) as featured_projects,
    coalesce(blog_posts.total, 0) as blog_posts,
    coalesce(certificates.total, 0) as certificates,
    coalesce(educations.total, 0) as educations,
    coalesce(experiences.total, 0) as experiences,
    coalesce(technologies.total, 0) as technologies,
    about_rows.total is not null as has_about,
    coalesce(jobs.total, 0) as job_descriptions
from {{ iceberg_input('dim_users') }} u
left join projects p on p.owner_id = u.id
{% for label in counts %}
left join {{ label }} on {{ label }}.owner_id = u.id
{% endfor %}
left join jobs on jobs.owner_id = u.id
