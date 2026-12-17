{{ config(materialized='view', schema='INTEGRATION') }}

with observations as (
    select
        c.source_system,
        c.source_customer_id,
        c.knowledge_cutoff,
        c.observed_at,
        c.evidence_type,
        e.evidence_value,
        c.candidate_crm_customer_id,
        case
            when c.evidence_type is distinct from case c.source_system
                     when 'web' then 'web_user_id'
                     when 'pos' then 'loyalty_id'
                     when 'mobile' then 'email'
                 end
              or e.evidence_status is null
              or e.evidence_status is distinct from c.evidence_status
              or e.evidence_status not in ('VALID', 'MISSING')
              or (e.evidence_status = 'VALID' and e.evidence_value is null)
              or (e.evidence_status = 'MISSING' and e.evidence_value is not null)
                then 'INVALID_EVIDENCE'
            when c.candidate_count > 1 or c.candidate_status = 'MULTIPLE_CANDIDATES'
                then 'AMBIGUOUS_CRM'
            when c.candidate_status = 'UNIQUE_CANDIDATE'
              and c.candidate_count = 1 and c.evidence_status = 'VALID'
              and c.candidate_crm_customer_id is not null
              and c.candidate_crm_occurrence_key is not null then null
            when c.candidate_count = 0 and c.candidate_crm_customer_id is null
              and c.candidate_crm_occurrence_key is null and (
                  (c.evidence_status = 'MISSING' and c.candidate_status = 'MISSING_EVIDENCE')
                  or (c.evidence_status = 'VALID' and c.candidate_status = 'NO_CANDIDATE')
              ) then null
            else 'INVALID_EVIDENCE'
        end as direct_conflict
    from {{ ref('int_identity_candidates') }} c
    left join {{ ref('int_identity_evidence') }} e
        on e.source_system = c.source_system
       and e.source_occurrence_key = c.source_occurrence_key
       and e.source_customer_id = c.source_customer_id
       and e.evidence_type = c.evidence_type
       and e.observed_at = c.observed_at
       and e.ingested_at = c.ingested_at
),

token_claims as (
    select
        source_system, source_customer_id, knowledge_cutoff,
        evidence_type, evidence_value, min(observed_at) as first_seen
    from observations
    where evidence_value is not null
      and (direct_conflict is null or direct_conflict = 'AMBIGUOUS_CRM')
    group by source_system, source_customer_id, knowledge_cutoff, evidence_type, evidence_value
),

sharing as (
    -- Count claimants, not repeated observations by one claimant.
    select
        source_system, source_customer_id, knowledge_cutoff, first_seen,
        nth_value(first_seen, 2) over (
            partition by source_system, knowledge_cutoff, evidence_type, evidence_value
            order by first_seen, source_customer_id
            rows between unbounded preceding and unbounded following
        ) as shared_at
    from token_claims
),

owner_claims as (
    select
        source_system, source_customer_id, knowledge_cutoff,
        candidate_crm_customer_id, min(observed_at) as first_seen
    from observations
    where direct_conflict is null and candidate_crm_customer_id is not null
    group by source_system, source_customer_id, knowledge_cutoff, candidate_crm_customer_id
),

owners as (
    select
        source_system, source_customer_id, knowledge_cutoff, first_seen,
        row_number() over (
            partition by source_system, source_customer_id, knowledge_cutoff
            order by first_seen, candidate_crm_customer_id
        ) as owner_number
    from owner_claims
),

signals as (
    select
        source_system, source_customer_id, knowledge_cutoff,
        observed_at as conflict_from, direct_conflict as conflict_reason
    from observations
    where direct_conflict is not null

    union all

    select
        source_system, source_customer_id, knowledge_cutoff,
        case when first_seen > shared_at then first_seen else shared_at end,
        'SHARED_TOKEN'
    from sharing
    where shared_at is not null

    union all

    select
        source_system, source_customer_id, knowledge_cutoff, first_seen, 'CONTRADICTORY_CRM'
    from owners
    where owner_number = 2
),

ranked as (
    select
        source_system, source_customer_id, knowledge_cutoff, conflict_from, conflict_reason,
        row_number() over (
            partition by source_system, source_customer_id, knowledge_cutoff
            order by conflict_from, case conflict_reason
                when 'INVALID_EVIDENCE' then 1
                when 'AMBIGUOUS_CRM' then 2
                when 'CONTRADICTORY_CRM' then 3
                when 'SHARED_TOKEN' then 4
            end
        ) as reason_rank
    from signals
)

select source_system, source_customer_id, knowledge_cutoff, conflict_from, conflict_reason
from ranked
where reason_rank = 1
