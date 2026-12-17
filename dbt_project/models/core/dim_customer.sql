{{ config(materialized='table', schema='CORE') }}

{% set attrs = [
    'anchor_source', 'anchor_is_synthetic', 'crm_customer_id', 'customer_name',
    'city', 'loyalty_tier', 'profile_source', 'is_synthetic_profile'
] %}
with periods as (
    select *
    from {{ ref('int_customer_profile_periods') }}
),

previous as (
    select *,
        lag(valid_to) over (
            partition by customer_id order by valid_from
        ) as previous_end,
        {% for col in attrs %}
        lag({{ col }}) over (
            partition by customer_id order by valid_from
        ) as previous_{{ col }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from periods
),

marked as (
    select *, case
        when previous_end is distinct from valid_from
        {% for col in attrs %}
          or {{ col }} is distinct from previous_{{ col }}
        {% endfor %}
        then 1 else 0 end as new_version
    from previous
),

numbered as (
    select *,
        sum(new_version) over (
            partition by customer_id order by valid_from rows unbounded preceding
        ) as version_group
    from marked
),

collapsed as (
    select customer_id, {{ attrs | join(', ') }}, knowledge_cutoff,
        min(valid_from) as valid_from,
        case when count(valid_to) < count(*) then null else max(valid_to) end as valid_to
    from numbered
    group by customer_id, {{ attrs | join(', ') }}, knowledge_cutoff, version_group
)

select sha2('customer-version:v1:' || customer_id || ':' ||
            to_char(valid_from, 'YYYYMMDDHH24MISSFF6'), 256) as customer_sk,
    customer_id, {{ attrs | join(', ') }},
    valid_from, valid_to, valid_to is null as is_current,
    false as is_unknown, knowledge_cutoff
from collapsed

union all

select sha2('unknown:customer', 256), sha2('unknown:customer', 256),
    'unknown', null, null, null, null, null, null, null,
    cast(null as timestamp_ntz(6)), cast(null as timestamp_ntz(6)),
    true, true, {{ identity_knowledge_cutoff() }}
