{{ config(severity='error') }}

select d.source_system, count(*) as unsafe_decisions
from {{ ref('int_identity_decisions') }} d
inner join {{ ref('int_identity_candidates') }} c
    on c.source_system = d.source_system
   and c.source_occurrence_key = d.source_occurrence_key
   and c.knowledge_cutoff = d.knowledge_cutoff
left join {{ ref('int_identity_conflicts') }} f
    on f.source_system = c.source_system
   and f.source_customer_id = c.source_customer_id
   and f.knowledge_cutoff = c.knowledge_cutoff
   and f.conflict_from <= c.observed_at
where d.conflict_from is distinct from f.conflict_from
   or d.match_status is distinct from case
       when f.conflict_from is not null then 'CONFLICT'
       when c.candidate_status = 'UNIQUE_CANDIDATE' then 'MATCHED'
       when c.candidate_status in ('NO_CANDIDATE', 'MISSING_EVIDENCE') then 'STANDALONE'
       else 'CONFLICT'
   end
   or d.decision_reason is distinct from case
       when f.conflict_from is not null then f.conflict_reason
       when c.candidate_count = 0 then c.candidate_status
       when c.source_system = 'web' then 'EXACT_WEB_ID'
       when c.source_system = 'pos' then 'EXACT_LOYALTY_ID'
       when c.source_system = 'mobile' then 'EXACT_SYNTHETIC_EMAIL'
   end
   or (d.match_status = 'MATCHED' and (
       c.candidate_count is distinct from 1
       or c.evidence_status is distinct from 'VALID'
       or d.matched_crm_customer_id is null
       or d.matched_crm_occurrence_key is null
       or d.matched_crm_customer_id is distinct from c.candidate_crm_customer_id
       or d.matched_crm_occurrence_key is distinct from c.candidate_crm_occurrence_key
   ))
   or (d.match_status <> 'MATCHED' and (
       d.matched_crm_customer_id is not null or d.matched_crm_occurrence_key is not null
   ))
group by d.source_system
