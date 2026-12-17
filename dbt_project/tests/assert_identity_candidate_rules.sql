{{ config(severity='error') }}

with evidence as (
    select * from {{ ref('int_identity_evidence') }}
),

actual as (
    select * from {{ ref('int_identity_candidates') }}
),

crm as (
    select * from evidence where source_system = 'crm'
),

eligible as (
    -- Independently exclude a matched CRM row if a later version was already visible.
    select
        a.source_system,
        a.source_occurrence_key,
        count(distinct c.source_customer_id) as owner_count,
        case when count(*) = 1 then min(c.source_customer_id) end as owner_id,
        case when count(*) = 1 then min(c.source_occurrence_key) end as owner_version
    from actual a
    inner join evidence e
        on e.source_system = a.source_system
       and e.source_occurrence_key = a.source_occurrence_key
    inner join crm c
        on c.evidence_type = e.evidence_type
       and c.evidence_value = e.evidence_value
       and c.observed_at <= a.observed_at
       and c.ingested_at <= a.knowledge_cutoff
    left join crm newer
        on newer.source_customer_id = c.source_customer_id
       and newer.evidence_type = c.evidence_type
       and newer.observed_at > c.observed_at
       and newer.observed_at <= a.observed_at
       and newer.ingested_at <= a.knowledge_cutoff
    where e.evidence_status = 'VALID'
      and c.evidence_status = 'VALID'
      and newer.source_occurrence_key is null
    group by a.source_system, a.source_occurrence_key
)

select a.source_system, count(*) as failure_count
from actual a
left join eligible e
    on a.source_system = e.source_system
   and a.source_occurrence_key = e.source_occurrence_key
where a.evidence_type is distinct from case a.source_system
          when 'web' then 'web_user_id'
          when 'pos' then 'loyalty_id'
          when 'mobile' then 'email'
      end
   or a.candidate_count is distinct from coalesce(e.owner_count, 0)
   or a.candidate_crm_customer_id is distinct from e.owner_id
   or a.candidate_crm_occurrence_key is distinct from e.owner_version
   or (a.candidate_count = 1 and (e.owner_id is null or e.owner_version is null))
   or a.candidate_status is distinct from case
          when a.evidence_status = 'MISSING' then 'MISSING_EVIDENCE'
          when a.evidence_status is distinct from 'VALID' then 'INVALID_EVIDENCE'
          when e.owner_count is null then 'NO_CANDIDATE'
          when e.owner_count = 1 then 'UNIQUE_CANDIDATE'
          else 'MULTIPLE_CANDIDATES'
      end
group by a.source_system

union all

select 'crm', count(*)
from (
    select source_customer_id, evidence_type, observed_at
    from crm
    group by source_customer_id, evidence_type, observed_at
    having count(*) > 1
) duplicate_starts
having count(*) > 0
