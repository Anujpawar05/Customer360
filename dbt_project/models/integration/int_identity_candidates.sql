{{ config(materialized='view', schema='INTEGRATION') }}

with visible as (
    select *
    from {{ ref('int_identity_evidence') }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
),

activities as (
    select *
    from visible
    where source_system in ('web', 'pos', 'mobile')
      and observed_at <= {{ identity_knowledge_cutoff() }}
),

crm_periods as (
    -- Compute the end before filtering tokens. A null replacement retires the old token.
    select
        source_customer_id as crm_customer_id,
        source_occurrence_key as crm_occurrence_key,
        evidence_type,
        evidence_value,
        evidence_status,
        observed_at as valid_from,
        count(*) over (
            partition by source_customer_id, evidence_type, observed_at
        ) as versions_at_start,
        lead(observed_at) over (
            partition by source_customer_id, evidence_type
            order by observed_at
        ) as valid_to
    from visible
    where source_system = 'crm'
),

owners as (
    select
        a.source_system,
        a.source_occurrence_key,
        count(distinct c.crm_customer_id) as candidate_count,
        case when count(*) = 1 then min(c.crm_customer_id) end as candidate_crm_customer_id,
        case when count(*) = 1 then min(c.crm_occurrence_key) end as candidate_crm_occurrence_key
    from activities a
    inner join crm_periods c
        on a.evidence_type = c.evidence_type
       and a.evidence_value = c.evidence_value
       and a.observed_at >= c.valid_from
       and (c.valid_to is null or a.observed_at < c.valid_to)
    where a.evidence_status = 'VALID'
      and c.evidence_status = 'VALID'
      and c.versions_at_start = 1
      and (
          (a.source_system = 'web' and a.evidence_type = 'web_user_id')
          or (a.source_system = 'pos' and a.evidence_type = 'loyalty_id')
          or (a.source_system = 'mobile' and a.evidence_type = 'email')
      )
    group by a.source_system, a.source_occurrence_key
)

select
    a.source_system,
    a.source_customer_id,
    a.source_occurrence_key,
    a.evidence_type,
    a.evidence_status,
    a.observed_at,
    a.ingested_at,
    {{ identity_knowledge_cutoff() }} as knowledge_cutoff,
    coalesce(o.candidate_count, 0) as candidate_count,
    o.candidate_crm_customer_id,
    o.candidate_crm_occurrence_key,
    case
        when a.evidence_status = 'MISSING' then 'MISSING_EVIDENCE'
        when a.evidence_status is distinct from 'VALID' then 'INVALID_EVIDENCE'
        when o.candidate_count is null then 'NO_CANDIDATE'
        when o.candidate_count = 1 then 'UNIQUE_CANDIDATE'
        else 'MULTIPLE_CANDIDATES'
    end as candidate_status,
    a.batch_id,
    a.contract_version,
    a.is_synthetic,
    a.source_locator
from activities a
left join owners o
    on a.source_system = o.source_system
   and a.source_occurrence_key = o.source_occurrence_key
