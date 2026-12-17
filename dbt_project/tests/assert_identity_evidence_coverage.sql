{{ config(severity='error') }}

with expected as (
    select 'web' as source_system, source_occurrence_key, 'web_user_id' as evidence_type
    from {{ ref('int_web_events') }}

    union all
    select 'pos', source_occurrence_key, 'loyalty_id'
    from {{ ref('int_pos_transactions') }}

    union all
    select 'mobile', source_occurrence_key, 'email'
    from {{ ref('int_mobile_events') }}

    union all
    select 'crm', c.source_occurrence_key, k.evidence_type
    from {{ ref('int_crm_versions') }} c
    cross join (
        select 'web_user_id' as evidence_type
        union all select 'loyalty_id'
        union all select 'email'
    ) k
),

keys_to_check as (
    select source_system, source_occurrence_key, evidence_type, 1 as expected_row
    from expected

    union all

    select source_system, source_occurrence_key, evidence_type, 0 as expected_row
    from {{ ref('int_identity_evidence') }}
),

failures as (
    select source_system, source_occurrence_key, evidence_type
    from keys_to_check
    group by source_system, source_occurrence_key, evidence_type
    having sum(expected_row) <> 1 or count(*) <> 2
)

select source_system, evidence_type, count(*) as failing_keys
from failures
group by source_system, evidence_type
