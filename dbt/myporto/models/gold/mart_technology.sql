with usage_by_owner as (
    select lower(trim(t.name)) as technology, t.owner_id, count(*) as entries
    from {{ iceberg_input('dim_techstack') }} t
    join {{ ref('portfolio_summary') }} p on t.owner_id = p.owner_id
    where nullif(trim(t.name), '') is not null
    group by lower(trim(t.name)), t.owner_id
), totals as (
    select technology, count(*) as owners, cast(sum(entries) as bigint) as entries
    from usage_by_owner group by technology
)
select *, cast(dense_rank() over (order by owners desc) as bigint) as popularity_rank,
       cast(round(100.0 * owners / nullif((select count(*) from {{ ref('portfolio_summary') }}), 0), 2) as double)
           as adoption_pct
from totals
