{{ config(severity='error') }}

with current_profiles as (
    select * from {{ ref('dim_customer') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
      and not is_unknown
      and valid_from <= {{ identity_knowledge_cutoff() }}
      and (valid_to is null or {{ identity_knowledge_cutoff() }} < valid_to)
),
expected as (
    select customer_id from current_profiles
    {% for model in ['fact_events', 'fact_sessions', 'fact_transactions'] %}
    union
    select customer_id from {{ ref(model) }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
    {% endfor %}
),
missing as (
    select customer_id from expected
    except
    select customer_id from {{ ref('mart_customer_360') }}
),
extra as (
    select customer_id from {{ ref('mart_customer_360') }}
    except
    select customer_id from expected
)
select 'MISSING' as failure, customer_id from missing
union all
select 'UNEXPECTED', customer_id from extra
union all
select 'INVALID_METADATA', m.customer_id
from {{ ref('mart_customer_360') }} m
left join current_profiles d on m.customer_id = d.customer_id
where m.knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
   or m.is_unknown is distinct from (m.customer_id = sha2('unknown:customer', 256))
   or m.customer_status is distinct from (
       case when m.customer_id = sha2('unknown:customer', 256) then 'UNKNOWN'
            when d.customer_id is not null then 'CURRENT' else 'HISTORICAL_ACTIVITY' end)
union all
select 'PROFILE_MISMATCH', m.customer_id
from {{ ref('mart_customer_360') }} m
left join current_profiles d on m.customer_id = d.customer_id
where
{% for field in ['anchor_source','anchor_is_synthetic','city','loyalty_tier','profile_source','is_synthetic_profile'] %}
    m.{{ field }} is distinct from d.{{ field }}
    {% if not loop.last %} or {% endif %}
{% endfor %}
