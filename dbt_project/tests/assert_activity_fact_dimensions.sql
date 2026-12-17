{{ config(severity='error') }}

{% set fields = 'source_system, source_occurrence_key, source_customer_id, customer_id,
                  customer_sk, product_id, product_sk, channel_sk, date_key,
                  identity_status, knowledge_cutoff' %}

with activity as (
    select {{ fields }}, event_time as activity_time, null as store_id, null as store_sk
    from {{ ref('fact_events') }}
    union all
    select {{ fields }}, transaction_time, store_id, store_sk
    from {{ ref('fact_transactions') }}
),

invalid as (
    select a.source_system, a.source_occurrence_key
    from activity a
    left join {{ ref('int_identity_evidence') }} e
        on a.source_system = e.source_system and a.source_occurrence_key = e.source_occurrence_key
    left join {{ ref('bridge_customer_identity') }} b
        on e.source_system = b.source_system and e.source_customer_id = b.source_customer_id
        and a.activity_time >= b.valid_from and (b.valid_to is null or a.activity_time < b.valid_to)
        and a.knowledge_cutoff >= b.known_from and (b.known_to is null or a.knowledge_cutoff < b.known_to)
    left join {{ ref('dim_customer') }} d on a.customer_sk = d.customer_sk
        and a.knowledge_cutoff = d.knowledge_cutoff
    left join {{ ref('dim_product') }} p on p.product_sk = a.product_sk
    left join {{ ref('dim_channel') }} c on c.channel_sk = a.channel_sk
    left join {{ ref('dim_date') }} dt on dt.date_key = a.date_key
    left join {{ ref('dim_store') }} st on st.store_sk = a.store_sk
    where e.source_occurrence_key is null or a.source_customer_id is distinct from e.source_customer_id
        or d.customer_sk is null or d.customer_id is distinct from a.customer_id
        or (
            e.source_customer_id is not null and (
                b.customer_id is null or b.customer_id is distinct from a.customer_id
                or a.identity_status is distinct from b.match_status
                or d.is_unknown or d.valid_from > a.activity_time
                or (d.valid_to is not null and d.valid_to <= a.activity_time)
            )
        )
        or (
            e.source_customer_id is null and (
                not d.is_unknown or a.identity_status is distinct from 'UNRESOLVED'
            )
        )
        or p.product_sk is null or p.product_id is distinct from a.product_id
        or c.channel_sk is null or c.channel_name is distinct from a.source_system
        or dt.date_key is null
        or dt.date_key is distinct from cast(to_char(a.activity_time,'YYYYMMDD') as number(8,0))
        or (a.source_system = 'pos' and (
            st.store_sk is null or st.store_id is distinct from a.store_id
        ))
        or a.knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
)

select source_system, count(*) as failures from invalid group by source_system
