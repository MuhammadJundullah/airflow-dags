{% macro iceberg_input(name, layer=none) -%}
    {%- set catalog = env_var('DBT_SPARK_CATALOG', 'lake') -%}
    {%- set source_layer = layer or ('bronze' if 'silver' in model.tags else 'silver') -%}
    {%- set namespace = env_var('DBT_SPARK_' ~ source_layer | upper ~ '_SCHEMA', source_layer) -%}
    {%- for part in [catalog, namespace, name] -%}
        {%- if not modules.re.match('^[A-Za-z_][A-Za-z0-9_]*$', part) -%}
            {{ exceptions.raise_compiler_error('Invalid Iceberg identifier') }}
        {%- endif -%}
    {%- endfor -%}
    `{{ catalog }}`.`{{ namespace }}`.`{{ name }}`
{%- endmacro %}

{% macro jakarta_day(expr) -%}
    cast(from_utc_timestamp(cast({{ expr }} as timestamp), 'Asia/Jakarta') as date)
{%- endmacro %}

{% macro featured_column() -%}
    {%- if execute -%}
        {%- set columns = run_query('describe table ' ~ iceberg_input('fact_projects', 'bronze')) -%}
        {%- if 'featured' not in columns.columns[0].values() -%}
            {{ return('cast(null as boolean) as featured') }}
        {%- endif -%}
    {%- endif -%}
    featured
{%- endmacro %}
