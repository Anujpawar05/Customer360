{{ config(severity='error') }}

with events as (
    select * from {{ ref('fact_events') }}
),

owners as (
    select source_system, source_session_id, min(source_customer_id) as first_owner,
        max(source_customer_id) as last_owner, count(*) as observations,
        count(source_customer_id) as identified
    from events where source_session_id is not null
    group by source_system, source_session_id
),

eligibility as (
    select e.*,
        case when e.source_session_id is null then 'MISSING_SESSION'
             when o.first_owner is null or o.first_owner <> o.last_owner
                or o.observations <> o.identified then 'AMBIGUOUS_SESSION'
             else 'VALID_SESSION' end as expected_status
    from events e
    left join owners o on e.source_system = o.source_system and e.source_session_id = o.source_session_id
)

select source_system, count(*) as failures
from eligibility
where session_status is distinct from expected_status
   or session_key is distinct from case when expected_status = 'VALID_SESSION'
       then sha2('session:v1:' || source_system || ':' || source_session_id, 256) end
group by source_system
