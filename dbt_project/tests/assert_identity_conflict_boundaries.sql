{{ config(severity='error') }}

with candidates as (
    select * from {{ ref('int_identity_candidates') }}
),

claims as (
    select
        c.source_system, c.source_customer_id, c.knowledge_cutoff,
        e.evidence_type, e.evidence_value, min(c.observed_at) as first_use
    from candidates c
    inner join {{ ref('int_identity_evidence') }} e
        on e.source_system = c.source_system
       and e.source_occurrence_key = c.source_occurrence_key
    where e.evidence_status = 'VALID' and e.evidence_value is not null
    group by c.source_system, c.source_customer_id, c.knowledge_cutoff,
             e.evidence_type, e.evidence_value
),

neighbors as (
    select
        source_system, source_customer_id, knowledge_cutoff, first_use,
        lag(first_use) over (
            partition by source_system, knowledge_cutoff, evidence_type, evidence_value
            order by first_use, source_customer_id
        ) as previous_use,
        lead(first_use) over (
            partition by source_system, knowledge_cutoff, evidence_type, evidence_value
            order by first_use, source_customer_id
        ) as next_use
    from claims
),

history as (
    select
        source_system, source_customer_id, knowledge_cutoff, observed_at, candidate_status,
        min(candidate_crm_customer_id) over (
            partition by source_system, source_customer_id, knowledge_cutoff
            order by observed_at, source_occurrence_key
            rows between unbounded preceding and current row
        ) as min_owner,
        max(candidate_crm_customer_id) over (
            partition by source_system, source_customer_id, knowledge_cutoff
            order by observed_at, source_occurrence_key
            rows between unbounded preceding and current row
        ) as max_owner
    from candidates
),

markers as (
    select source_system, source_customer_id, knowledge_cutoff,
           case when previous_use is null then next_use else first_use end as expected_at
    from neighbors
    where previous_use is not null or next_use is not null

    union all

    select source_system, source_customer_id, knowledge_cutoff, observed_at
    from history
    where candidate_status in ('INVALID_EVIDENCE', 'MULTIPLE_CANDIDATES')
       or min_owner <> max_owner
),

boundaries as (
    select source_system, source_customer_id, knowledge_cutoff,
           min(expected_at) as expected_at, null as actual_at
    from markers
    group by source_system, source_customer_id, knowledge_cutoff

    union all

    select source_system, source_customer_id, knowledge_cutoff, null, conflict_from
    from {{ ref('int_identity_conflicts') }}
),

failures as (
    select source_system, source_customer_id, knowledge_cutoff
    from boundaries
    group by source_system, source_customer_id, knowledge_cutoff
    having count(*) <> 2 or count(actual_at) <> 1
        or min(expected_at) is distinct from min(actual_at)
)

select source_system, count(*) as invalid_boundaries
from failures
group by source_system
