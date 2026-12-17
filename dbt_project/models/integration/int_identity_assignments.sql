{{ config(materialized='view', schema='INTEGRATION') }}

with periods as (
    select * from {{ ref('int_identity_periods') }}
),

anchors as (
    select owner_crm_id, source_customer_id as web_id, valid_from, valid_to
    from periods
    where source_system = 'web' and match_status = 'MATCHED'
),

edges as (
    select owner_crm_id, valid_from as edge_at from anchors
    union
    select owner_crm_id, valid_to from anchors where valid_to is not null
),

-- Split every member of the CRM group when an observed web anchor starts or ends.
slices as (
    select p.*, p.valid_from as starts_at from periods p
    union all
    select p.*, e.edge_at from periods p
    inner join edges e on p.owner_crm_id = e.owner_crm_id
        and e.edge_at > p.valid_from and (p.valid_to is null or e.edge_at < p.valid_to)
),

anchored as (
    select s.*, a.web_id,
        lead(starts_at) over (
            partition by source_system, source_customer_id order by starts_at
        ) as ends_at
    from slices s
    left join anchors a on s.owner_crm_id = a.owner_crm_id
        and s.starts_at >= a.valid_from and (a.valid_to is null or s.starts_at < a.valid_to)
)

select
    source_system, source_customer_id,
    sha2('customer:v1:' || case
        when web_id is not null then 'web:' || web_id
        when owner_crm_id is not null then 'crm:' || owner_crm_id
        else source_system || ':' || source_customer_id end, 256) as customer_id,
    owner_crm_id,
    case when source_system = 'crm' and web_id is not null then 'MATCHED'
         else match_status end as match_status,
    case when source_system = 'crm' and web_id is not null then 'WEB_ANCHOR'
         else match_rule end as match_rule,
    evidence_ref, batch_id, is_synthetic,
    starts_at as valid_from, ends_at as valid_to,
    knowledge_cutoff, '1.0' as rule_version
from anchored
