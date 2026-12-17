{{ config(materialized='view', schema='INTEGRATION') }}

with classified as (
    select
        c.*,
        f.conflict_from,
        f.conflict_reason,
        case
            when f.conflict_from is not null then 'CONFLICT'
            when c.candidate_status = 'UNIQUE_CANDIDATE'
             and c.candidate_count = 1 and c.evidence_status = 'VALID'
             and c.candidate_crm_customer_id is not null
             and c.candidate_crm_occurrence_key is not null then 'MATCHED'
            when c.candidate_status in ('MISSING_EVIDENCE', 'NO_CANDIDATE')
             and c.candidate_count = 0 then 'STANDALONE'
            else 'CONFLICT'
        end as match_status
    from {{ ref('int_identity_candidates') }} c
    left join {{ ref('int_identity_conflicts') }} f
        on f.source_system = c.source_system
       and f.source_customer_id = c.source_customer_id
       and f.knowledge_cutoff = c.knowledge_cutoff
       and c.observed_at >= f.conflict_from
)

select
    source_system,
    source_customer_id,
    source_occurrence_key,
    observed_at,
    ingested_at,
    knowledge_cutoff,
    evidence_type,
    candidate_count,
    match_status,
    case
        when match_status = 'CONFLICT' then coalesce(conflict_reason, 'INVALID_EVIDENCE')
        when match_status = 'STANDALONE' then candidate_status
        when evidence_type = 'web_user_id' then 'EXACT_WEB_ID'
        when evidence_type = 'loyalty_id' then 'EXACT_LOYALTY_ID'
        when evidence_type = 'email' then 'EXACT_SYNTHETIC_EMAIL'
    end as decision_reason,
    conflict_from,
    case when match_status = 'MATCHED' then candidate_crm_customer_id end as matched_crm_customer_id,
    case when match_status = 'MATCHED' then candidate_crm_occurrence_key end as matched_crm_occurrence_key,
    batch_id,
    contract_version,
    is_synthetic,
    source_locator
from classified
