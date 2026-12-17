{{ config(severity='error') }}

with current_map as (
    select * from {{ ref('bridge_customer_identity') }} where known_to is null
),

cutoff as (
    select coalesce(max(knowledge_cutoff), {{ identity_knowledge_cutoff() }}) as as_of_utc
    from {{ ref('int_identity_assignments') }}
),

starts as (
    select e.source_system, e.source_customer_id, min(e.observed_at) as first_at, 1 as observed
    from {{ ref('int_identity_evidence') }} e cross join cutoff k
    where e.ingested_at <= k.as_of_utc and e.observed_at <= k.as_of_utc
    group by e.source_system, e.source_customer_id

    union all

    select source_system, source_customer_id, min(valid_from), 0
    from current_map
    group by source_system, source_customer_id
),

mismatches as (
    select source_system, source_customer_id
    from starts
    group by source_system, source_customer_id, first_at
    having count(*) <> 2 or sum(observed) <> 1
),

activities as (
    select d.source_system, d.source_occurrence_key
    from {{ ref('int_identity_decisions') }} d
    left join current_map b
        on b.source_system = d.source_system and b.source_customer_id = d.source_customer_id
       and b.valid_from <= d.observed_at and (b.valid_to is null or d.observed_at < b.valid_to)
    group by d.source_system, d.source_occurrence_key, d.match_status,
             d.matched_crm_customer_id, d.knowledge_cutoff
    having count(b.customer_id) <> 1 or max(b.known_from) > d.knowledge_cutoff
        or (min(b.match_status) <> 'CONFLICT' and (
            min(b.match_status) is distinct from d.match_status
            or min(b.owner_crm_id) is distinct from d.matched_crm_customer_id
        ))
),

disputes as (
    select f.source_system, f.source_customer_id
    from {{ ref('int_identity_conflicts') }} f
    left join current_map b
        on b.source_system = f.source_system and b.source_customer_id = f.source_customer_id
       and b.valid_from <= f.conflict_from and b.valid_to is null
       and b.match_status = 'CONFLICT' and b.owner_crm_id is null
    group by f.source_system, f.source_customer_id
    having count(b.customer_id) <> 1
)

select 'IDENTITY' as problem, count(*) as failures from mismatches having count(*) > 0
union all
select 'ACTIVITY', count(*) from activities having count(*) > 0
union all
select 'CONFLICT', count(*) from disputes having count(*) > 0
