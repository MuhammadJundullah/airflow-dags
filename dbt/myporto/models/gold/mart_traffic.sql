-- Count public page requests, not unique visitors. Strip query strings and fragments.
with requests as (
    select {{ jakarta_day('event_timestamp') }} as visit_date,
           coalesce(service, 'unknown') as service, coalesce(environment, 'unknown') as environment,
           regexp_replace(path, '[?#].*$', '') as page_path,
           coalesce(nullif(trim(trace_id), ''),
                    concat('kafka:', kafka_topic, ':', cast(kafka_partition as string), ':', cast(kafka_offset as string))) as request_id
    from {{ iceberg_input('app_logs', 'bronze') }}
    where message = 'Request received' and upper(method) = 'GET'
      and event_timestamp is not null and path like '/%'
)
select visit_date, service, environment, page_path,
       count(distinct request_id) + count(*) filter (where request_id is null) as page_requests
from requests
where not (page_path rlike '(?i)^/(api|admin|_next|login|register|maintenance)(/|$)|[.][^/]+$')
group by visit_date, service, environment, page_path
