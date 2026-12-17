{% macro identity_knowledge_cutoff() -%}
    {%- set fmt = '%Y-%m-%dT%H:%M:%S.%fZ' -%}
    {%- set raw = var('identity_knowledge_cutoff_utc', run_started_at.strftime(fmt)) -%}
    {%- set instant = modules.datetime.datetime.strptime(raw, fmt) -%}
    to_timestamp_ntz(
        '{{ instant.strftime("%Y-%m-%d %H:%M:%S.%f") }}',
        'YYYY-MM-DD HH24:MI:SS.FF6'
    )
{%- endmacro %}
