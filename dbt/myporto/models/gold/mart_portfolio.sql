-- Six equally weighted sections. Only published projects count.
with sections as (
    select p.owner_id, p.username,
        exists(select 1 from {{ iceberg_input('dim_about') }} a
               where a.owner_id = p.owner_id and a.about is not null) as has_bio,
        p.published_projects > 0 as has_published_project,
        p.certificates > 0 as has_certificate,
        p.educations > 0 as has_education,
        p.experiences > 0 as has_experience,
        p.technologies > 0 as has_technology
    from {{ ref('portfolio_summary') }} p
), scores as (
    select *, cast(has_bio as int) + cast(has_published_project as int) + cast(has_certificate as int)
        + cast(has_education as int) + cast(has_experience as int) + cast(has_technology as int) as completed_sections
    from sections
)
select *, 6 - completed_sections as missing_sections,
       cast(round(100.0 * completed_sections / 6, 2) as double) as completeness_pct
from scores
