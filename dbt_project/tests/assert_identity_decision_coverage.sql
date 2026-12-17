{{ config(severity='error') }}

with observations as (
    {% for relation in ['int_identity_candidates', 'int_identity_decisions'] %}
    select
        source_system, source_customer_id, source_occurrence_key,
        observed_at, ingested_at, knowledge_cutoff, evidence_type,
        candidate_count, batch_id, contract_version, is_synthetic, source_locator,
        {{ loop.index0 }} as is_decision
    from {{ ref(relation) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

failures as (
    select source_system, source_occurrence_key
    from observations
    group by source_system, source_customer_id, source_occurrence_key,
             observed_at, ingested_at, knowledge_cutoff, evidence_type,
             candidate_count, batch_id, contract_version, is_synthetic, source_locator
    having count(*) <> 2 or sum(is_decision) <> 1
)

select source_system, count(*) as failing_keys
from failures
group by source_system
