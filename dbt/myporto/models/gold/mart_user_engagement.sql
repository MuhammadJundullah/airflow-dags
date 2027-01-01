-- Snapshot proxy: each item has a creation and at most one observable later edit.
with activity as (
    {% for source in ['dim_about', 'dim_techstack', 'fact_projects', 'fact_certificates', 'fact_experiences'] %}
    select owner_id, created_at, updated_at from {{ iceberg_input(source, 'bronze') }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
), items as (
    select owner_id, created_at,
           case when updated_at > created_at or created_at is null then updated_at end as edited_at
    from activity
), events as (
    select owner_id, kind, {{ jakarta_day('activity_at') }} as activity_day
    from items
    lateral view stack(2, 'created_at', created_at, 'edited_at', edited_at) s as kind, activity_at
    where activity_at is not null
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
