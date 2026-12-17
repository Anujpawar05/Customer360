{{ config(severity='error') }}

with current_map as (
    select * from {{ ref('bridge_customer_identity') }} where known_to is null
),

invalid as (
    select b.source_system
    from current_map b
    left join current_map c
        on c.source_system = 'crm' and c.source_customer_id = b.owner_crm_id
       and c.valid_from <= b.valid_from and (c.valid_to is null or c.valid_to > b.valid_from)
    left join current_map w
        on w.source_system = 'web' and w.owner_crm_id = b.owner_crm_id
       and w.match_status = 'MATCHED'
       and w.valid_from <= b.valid_from and (w.valid_to is null or w.valid_to > b.valid_from)
    where b.match_rule = 'OWNER_UNVERIFIED'
       or (b.source_system = 'crm' and b.owner_crm_id is distinct from b.source_customer_id)
       or (b.source_system <> 'crm' and
           (b.match_status = 'MATCHED') <> (b.owner_crm_id is not null))
       or (b.owner_crm_id is not null and (
            c.customer_id is distinct from b.customer_id
            or (c.valid_to is not null and (b.valid_to is null or b.valid_to > c.valid_to))
       ))
       or b.customer_id is distinct from sha2('customer:v1:' || case
           when w.source_customer_id is not null then 'web:' || w.source_customer_id
           when b.owner_crm_id is not null then 'crm:' || b.owner_crm_id
           else b.source_system || ':' || b.source_customer_id end, 256)
)

select source_system, count(*) as failures from invalid group by source_system
