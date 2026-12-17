{{ config(severity='error') }}

with eligible as (
    select *
    from {{ ref('mart_customer_360') }}
    where not is_unknown and knowledge_cutoff = {{ identity_knowledge_cutoff() }}
),
observation as (
    select max(last_activity_at) as observation_reference_at from eligible
),
pos as (
    select customer_id, max(transaction_time) as last_pos_at
    from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
    group by customer_id
),
expected as (
    select e.*, r.observation_reference_at, p.last_pos_at,
        case when web_event_count > 0 then 1 else 0 end
        + case when mobile_event_count > 0 then 1 else 0 end
        + case when pos_line_count > 0 then 1 else 0 end as channel_count
    from eligible e cross join observation r
    left join pos p on e.customer_id = p.customer_id
)
select s.customer_id
from {{ ref('mart_customer_segments') }} s
inner join expected e on s.customer_id = e.customer_id
where
    {% for field in ['customer_status','web_event_count','mobile_event_count',
        'pos_line_count','pos_transaction_count','synthetic_pos_amount',
        'last_activity_at','last_pos_at','observation_reference_at'] %}
    s.{{ field }} is distinct from e.{{ field }} or
    {% endfor %}
    s.digital_cart_event_count is distinct from (e.web_cart_count + e.mobile_cart_count)
    or s.digital_purchase_event_count is distinct from (e.web_purchase_count + e.mobile_purchase_count)
    or s.active_channel_count is distinct from e.channel_count
    or s.activity_recency_days is distinct from datediff('day', e.last_activity_at, e.observation_reference_at)
    or s.pos_recency_days is distinct from datediff('day', e.last_pos_at, e.observation_reference_at)
    or (e.pos_line_count > 0 and e.last_pos_at is null)
    or (e.pos_line_count = 0 and e.last_pos_at is not null)
    or s.activity_recency_days < 0 or s.pos_recency_days < 0
    or s.segment_rule_version is distinct from '1.0'
    or s.primary_segment is distinct from (
        case when e.customer_status = 'HISTORICAL_ACTIVITY' then 'HISTORICAL_ACTIVITY'
             when e.channel_count = 0 then 'NO_OBSERVED_ACTIVITY'
             when e.channel_count > 1 then 'OMNICHANNEL'
             when e.pos_line_count > 0 then
                 case when e.pos_transaction_count > 1 then 'POS_REPEAT' else 'POS_SINGLE' end
             when e.web_purchase_count + e.mobile_purchase_count > 0 then 'DIGITAL_PURCHASE_EVENT'
             when e.web_cart_count + e.mobile_cart_count > 0 then 'DIGITAL_CART'
             else 'DIGITAL_BROWSE' end)
