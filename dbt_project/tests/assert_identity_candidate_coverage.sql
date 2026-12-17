{{ config(severity='error') }}

with actual as (
    select * from {{ ref('int_identity_candidates') }}
),

cutoff as (
    -- A later dbt test invocation must use the view's build cutoff.
    select coalesce(min(knowledge_cutoff), {{ identity_knowledge_cutoff() }}) as as_of_utc
    from actual
),

rows_to_check as (
    select
        e.source_system, e.source_occurrence_key, e.source_customer_id,
        e.observed_at, e.ingested_at, e.batch_id, e.evidence_type, e.evidence_status,
        e.contract_version, e.is_synthetic, e.source_locator,
        k.as_of_utc as knowledge_cutoff, 1 as expected_row
    from {{ ref('int_identity_evidence') }} e
    cross join cutoff k
    where e.source_system in ('web', 'pos', 'mobile')
      and e.ingested_at <= k.as_of_utc
      and e.observed_at <= k.as_of_utc

    union all

    select
        source_system, source_occurrence_key, source_customer_id,
        observed_at, ingested_at, batch_id, evidence_type, evidence_status,
        contract_version, is_synthetic, source_locator, knowledge_cutoff, 0
    from actual
),

failures as (
    select source_system, source_occurrence_key
    from rows_to_check
    group by source_system, source_occurrence_key, source_customer_id,
             observed_at, ingested_at, batch_id, evidence_type, evidence_status,
             contract_version, is_synthetic, source_locator, knowledge_cutoff
    having count(*) <> 2 or sum(expected_row) <> 1
)

select source_system, count(*) as failure_count
from failures
group by source_system
