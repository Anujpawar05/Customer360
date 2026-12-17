{{ config(materialized='table', schema='MARTS') }}

with eligible as (
    select customer_id, knowledge_cutoff, customer_status,
        web_event_count, mobile_event_count,
        web_cart_count + mobile_cart_count as digital_cart_event_count,
        web_purchase_count + mobile_purchase_count as digital_purchase_event_count,
        pos_line_count, pos_transaction_count, synthetic_pos_amount,
        last_activity_at
    from {{ ref('mart_customer_360') }}
    where not is_unknown
        and knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and (last_activity_at is null or last_activity_at <= {{ identity_knowledge_cutoff() }})
),
observation as (
    select max(last_activity_at) as observation_reference_at
    from eligible
),
pos_activity as (
    select customer_id, max(transaction_time) as last_pos_at
    from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and transaction_time <= {{ identity_knowledge_cutoff() }}
        and ingested_at <= {{ identity_knowledge_cutoff() }}
    group by customer_id
),
measured as (
    select e.*, o.observation_reference_at, p.last_pos_at,
        datediff('day', e.last_activity_at, o.observation_reference_at) as activity_recency_days,
        datediff('day', p.last_pos_at, o.observation_reference_at) as pos_recency_days,
        case when e.web_event_count > 0 then 1 else 0 end
        + case when e.mobile_event_count > 0 then 1 else 0 end
        + case when e.pos_line_count > 0 then 1 else 0 end as active_channel_count
    from eligible e
    cross join observation o
    left join pos_activity p on e.customer_id = p.customer_id
)
select *,
    '1.0' as segment_rule_version,
    case
        when customer_status = 'HISTORICAL_ACTIVITY' then 'HISTORICAL_ACTIVITY'
        when active_channel_count = 0 then 'NO_OBSERVED_ACTIVITY'
        when active_channel_count >= 2 then 'OMNICHANNEL'
        when pos_transaction_count >= 2 then 'POS_REPEAT'
        when pos_line_count > 0 then 'POS_SINGLE'
        when digital_purchase_event_count > 0 then 'DIGITAL_PURCHASE_EVENT'
        when digital_cart_event_count > 0 then 'DIGITAL_CART'
        else 'DIGITAL_BROWSE'
    end as primary_segment
from measured
