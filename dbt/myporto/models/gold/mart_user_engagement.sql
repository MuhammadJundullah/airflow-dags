-- Snapshot proxy: each item has a creation and at most one observable later edit.
with activity as (
    {% for source in ['dim_about', 'dim_techstack', 'fact_projects', 'fact_certificates', 'fact_experiences', 'fact_blog_posts'] %}
    select owner_id,
           to_date(created_at, 'dd/MM/yyyy') as created_at,
           case when was_edited then to_date(updated_at, 'dd/MM/yyyy') end as edited_at
    from {{ iceberg_input(source, 'bronze') }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
), events as (
    select owner_id, kind, activity_day
    from activity
    lateral view stack(2, 'created_at', created_at, 'edited_at', edited_at) s as kind, activity_day
    where activity_day is not null
)
select p.owner_id, p.username,
       count(*) filter (where kind = 'created_at') as items_created,
       count(*) filter (where kind = 'edited_at') as items_edited,
       count(distinct activity_day) as active_days,
       min(activity_day) as first_activity_date,
       max(activity_day) as last_activity_date
from {{ ref('portfolio_summary') }} p
left join events on events.owner_id = p.owner_id
group by p.owner_id, p.username
