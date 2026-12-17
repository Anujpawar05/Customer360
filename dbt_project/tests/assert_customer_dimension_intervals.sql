{{ config(severity='error') }}

with versions as (
    select *,
        row_number() over (partition by customer_id order by valid_from) as seq,
        lag(valid_to) over (partition by customer_id order by valid_from) as previous_end
    from {{ ref('dim_customer') }}
    where not is_unknown
),

invalid as (
    select customer_sk
    from versions
    where valid_from is null or valid_from > knowledge_cutoff
       or valid_to <= valid_from or valid_to > knowledge_cutoff
       or (seq > 1 and (previous_end is null or previous_end > valid_from))
       or is_current is distinct from (valid_to is null)
       or anchor_source not in ('web','crm','pos','mobile')
       or anchor_is_synthetic is distinct from (anchor_source <> 'web')
       or customer_sk is distinct from sha2('customer-version:v1:' || customer_id || ':' ||
             to_char(valid_from, 'YYYYMMDDHH24MISSFF6'), 256)
       or customer_id = sha2('unknown:customer', 256)
       or (crm_customer_id is null and (
            customer_name is not null or city is not null or loyalty_tier is not null
            or profile_source is not null or is_synthetic_profile is not null
       ))
       or (crm_customer_id is not null and (
            profile_source is distinct from 'crm' or is_synthetic_profile is distinct from true
       ))
)

select 'INTERVAL' as problem, count(*) as failures from invalid having count(*) > 0

union all

select 'UNKNOWN', count(*)
from {{ ref('dim_customer') }}
where is_unknown
having count(*) <> 1 or count(case
    when customer_id = sha2('unknown:customer', 256) and customer_sk = customer_id
      and anchor_source = 'unknown' and valid_from is null and valid_to is null
      and anchor_is_synthetic is null and is_current
      and crm_customer_id is null and customer_name is null and city is null
      and loyalty_tier is null and profile_source is null and is_synthetic_profile is null
    then 1 end) <> 1

union all

select 'CUTOFF', count(*)
from {{ ref('dim_customer') }}
having count(distinct knowledge_cutoff) <> 1 or count(knowledge_cutoff) <> count(*)
    {% if var('identity_knowledge_cutoff_utc', none) is not none %}
    or min(knowledge_cutoff) <> {{ identity_knowledge_cutoff() }}
    {% endif %}
