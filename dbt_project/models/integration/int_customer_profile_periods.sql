{{ config(materialized='view', schema='INTEGRATION') }}

with bridge_at_cutoff as (
    select *
    from {{ ref('bridge_customer_identity') }}
    where known_from <= {{ identity_knowledge_cutoff() }}
      and (known_to is null or {{ identity_knowledge_cutoff() }} < known_to)
),

anchors as (
    select customer_id, source_system as anchor_source,
           is_synthetic as anchor_is_synthetic, valid_from, valid_to
    from bridge_at_cutoff
    where customer_id = sha2('customer:v1:' || source_system || ':' || source_customer_id, 256)
),

crm_mapping as (
    select customer_id, source_customer_id as crm_customer_id, valid_from, valid_to
    from bridge_at_cutoff where source_system = 'crm'
),

visible_crm as (
    select regexp_replace(crm_customer_id, '^[[:space:]]+|[[:space:]]+$', '') as crm_customer_id,
        customer_name, city, loyalty_tier, updated_at
    from {{ ref('int_crm_versions') }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
      and updated_at <= {{ identity_knowledge_cutoff() }}
      and is_synthetic = true
),

crm_versions as (
    select crm_customer_id, customer_name, city, loyalty_tier,
        updated_at as valid_from,
        lead(updated_at) over (
            partition by crm_customer_id order by updated_at
        ) as valid_to
    from visible_crm
),

profile_spans as (
    select m.customer_id, v.crm_customer_id, v.customer_name, v.city, v.loyalty_tier,
        case when m.valid_from > v.valid_from then m.valid_from else v.valid_from end as valid_from,
        case when m.valid_to is null then v.valid_to
             when v.valid_to is null then m.valid_to
             when m.valid_to < v.valid_to then m.valid_to else v.valid_to end as valid_to
    from crm_mapping m
    inner join crm_versions v on m.crm_customer_id = v.crm_customer_id
        and (m.valid_to is null or v.valid_from < m.valid_to)
        and (v.valid_to is null or m.valid_from < v.valid_to)
),

-- Include ends to preserve gaps when a CRM or standalone identity merges into another anchor.
boundaries as (
    select customer_id, valid_from as instant from anchors
    union
    select customer_id, valid_to from anchors where valid_to is not null
    union
    select customer_id, valid_from from profile_spans
    union
    select customer_id, valid_to from profile_spans where valid_to is not null
),

slices as (
    select customer_id, instant as valid_from,
        lead(instant) over (partition by customer_id order by instant) as valid_to
    from boundaries
)

select s.customer_id, a.anchor_source, a.anchor_is_synthetic,
    p.crm_customer_id, p.customer_name, p.city, p.loyalty_tier,
    case when p.crm_customer_id is not null then 'crm' end as profile_source,
    case when p.crm_customer_id is not null then true end as is_synthetic_profile,
    s.valid_from, s.valid_to, {{ identity_knowledge_cutoff() }} as knowledge_cutoff
from slices s
inner join anchors a on a.customer_id = s.customer_id
    and s.valid_from >= a.valid_from and (a.valid_to is null or s.valid_from < a.valid_to)
left join profile_spans p on p.customer_id = s.customer_id
    and s.valid_from >= p.valid_from and (p.valid_to is null or s.valid_from < p.valid_to)
