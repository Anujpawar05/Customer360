{{ config(severity='error') }}

{% set fields = 'source_system, source_customer_id, customer_id, owner_crm_id,
    match_status, match_rule, evidence_ref, batch_id, is_synthetic,
    valid_from, valid_to, rule_version' %}

with expected as (
    select * from {{ ref('int_identity_assignments') }}
),

actual as (
    select * from {{ ref('bridge_customer_identity') }} where known_to is null
),

combined as (
    select {{ fields }}, 1 as proposed from expected
    union all
    select {{ fields }}, 0 from actual
),

differences as (
    select source_system from combined
    group by {{ fields }}
    having count(*) <> 2 or sum(proposed) <> 1
)

select 'DIFFERENCE' as problem, count(*) as failures
from differences
having count(*) > 0

union all

select 'CUTOFF', count(*) from expected
having count(distinct knowledge_cutoff) > 1
    or count(knowledge_cutoff) <> count(*)
    or min(knowledge_cutoff) < (select max(known_from) from actual)
    {% if var('identity_knowledge_cutoff_utc', none) is not none %}
    or min(knowledge_cutoff) <> {{ identity_knowledge_cutoff() }}
    {% endif %}
