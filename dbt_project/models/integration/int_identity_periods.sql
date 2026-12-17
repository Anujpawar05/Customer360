{{ config(materialized='view', schema='INTEGRATION') }}

with evidence as (
    select * from {{ ref('int_identity_evidence') }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
      and observed_at <= {{ identity_knowledge_cutoff() }}
),

crm as (
    select *,
        lag(evidence_value) over (
            partition by source_customer_id, evidence_type order by observed_at
        ) as prior_value,
        row_number() over (
            partition by source_customer_id order by observed_at, evidence_type
        ) as first_version
    from evidence
    where source_system = 'crm'
),

-- A changed owner set ends an old match even without a later activity.
token_changes as (
    select evidence_type, evidence_value, observed_at, 1 as claimed
    from crm
    where evidence_value is not null and evidence_value is distinct from prior_value
    union all
    select evidence_type, prior_value, observed_at, 0
    from crm
    where prior_value is not null and evidence_value is distinct from prior_value
),

ownership as (
    select evidence_type, evidence_value, observed_at,
        lead(observed_at) over (
            partition by evidence_type, evidence_value order by observed_at
        ) as changed_at,
        lead(max(claimed)) over (
            partition by evidence_type, evidence_value order by observed_at
        ) as new_claim
    from token_changes
    group by evidence_type, evidence_value, observed_at
),

decisions as (
    select * from {{ ref('int_identity_decisions') }}
),

-- Only choose a representative occurrence after checking agreement at that instant.
instants as (
    select d.source_system, d.source_customer_id, d.knowledge_cutoff, d.observed_at,
        min(d.source_occurrence_key) as evidence_ref,
        min(d.matched_crm_customer_id) as proposed_owner,
        min(d.match_status) as status_at_time,
        min(d.decision_reason) as reason_at_time,
        min(d.match_status) <> max(d.match_status)
            or count(distinct d.matched_crm_customer_id) > 1 as disputed,
        min(o.changed_at) as changed_at,
        max(o.new_claim) as new_claim,
        count(o.observed_at) as covered
    from decisions d
    left join evidence e
        on e.source_system = d.source_system
       and e.source_occurrence_key = d.source_occurrence_key
    left join ownership o
        on d.match_status = 'MATCHED'
       and o.evidence_type = e.evidence_type and o.evidence_value = e.evidence_value
       and d.observed_at >= o.observed_at
       and (o.changed_at is null or d.observed_at < o.changed_at)
    group by d.source_system, d.source_customer_id, d.knowledge_cutoff, d.observed_at
),

activity as (
    select i.*, f.conflict_from, f.conflict_reason,
        lead(i.observed_at) over (
            partition by i.source_system, i.source_customer_id order by i.observed_at
        ) as next_at
    from instants i
    left join {{ ref('int_identity_conflicts') }} f
        on f.source_system = i.source_system and f.source_customer_id = i.source_customer_id
       and f.knowledge_cutoff = i.knowledge_cutoff
),

points as (
    select source_system, source_customer_id, knowledge_cutoff,
        observed_at as valid_from, evidence_ref,
        case when disputed then 'CONFLICT'
             when status_at_time = 'MATCHED' and covered = 0 then 'CONFLICT'
             else status_at_time end as match_status,
        case when disputed then 'MIXED_INSTANT'
             when status_at_time = 'MATCHED' and covered = 0 then 'OWNER_UNVERIFIED'
             else reason_at_time end as match_rule,
        proposed_owner
    from activity

    union all

    select source_system, source_customer_id, knowledge_cutoff,
        changed_at, evidence_ref,
        case when new_claim = 1 then 'CONFLICT' else 'STANDALONE' end,
        case when new_claim = 1 then 'CRM_TOKEN_DISPUTE' else 'TOKEN_RETIRED' end,
        null
    from activity
    where changed_at is not null and (next_at is null or changed_at < next_at)
      and (conflict_from is null or changed_at < conflict_from)

    union all

    select source_system, source_customer_id, knowledge_cutoff,
        conflict_from, evidence_ref, 'CONFLICT', conflict_reason, null
    from activity
    where conflict_from > observed_at and (next_at is null or conflict_from < next_at)

    union all

    select source_system, source_customer_id, {{ identity_knowledge_cutoff() }},
        observed_at, source_occurrence_key, 'STANDALONE', 'CRM_SELF', source_customer_id
    from crm
    where first_version = 1
),

states as (
    select *,
        case when match_status = 'MATCHED' or source_system = 'crm'
             then proposed_owner end as owner_crm_id,
        min(case when match_status = 'CONFLICT' then valid_from end) over (
            partition by source_system, source_customer_id
        ) as blocked_at
    from points
),

previous_state as (
    select *,
        {% for field in ['match_status', 'match_rule', 'owner_crm_id'] %}
        lag({{ field }}) over (
            partition by source_system, source_customer_id order by valid_from
        ) as prev_{{ field }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from states
    where blocked_at is null or valid_from <= blocked_at
),

periods as (
    select source_system, source_customer_id, knowledge_cutoff, match_status,
        match_rule, owner_crm_id, evidence_ref, valid_from,
        lead(valid_from) over (
            partition by source_system, source_customer_id order by valid_from
        ) as valid_to
    from previous_state
    where match_status is distinct from prev_match_status
       or match_rule is distinct from prev_match_rule
       or owner_crm_id is distinct from prev_owner_crm_id
)

select p.*, e.batch_id, e.is_synthetic
from periods p
inner join evidence e
    on e.source_system = p.source_system and e.source_occurrence_key = p.evidence_ref
   and (p.source_system <> 'crm' or e.evidence_type = 'web_user_id')
