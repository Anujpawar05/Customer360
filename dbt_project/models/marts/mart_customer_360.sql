{{ config(materialized='table', schema='MARTS') }}

with profiles as (
    select customer_id, anchor_source, anchor_is_synthetic,
        city, loyalty_tier, profile_source, is_synthetic_profile
    from {{ ref('dim_customer') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
      and not is_unknown
      and valid_from <= {{ identity_knowledge_cutoff() }}
      and (valid_to is null or {{ identity_knowledge_cutoff() }} < valid_to)
),
events as (
    select customer_id,
        {% for channel in ['web', 'mobile'] %}
        sum(case when source_system = '{{ channel }}' then 1 else 0 end) as {{ channel }}_event_count,
        {% for kind in ['view', 'cart', 'purchase'] %}
        sum(case when source_system = '{{ channel }}' and event_type = '{{ kind }}'
            then 1 else 0 end) as {{ channel }}_{{ kind }}_count,
        {% endfor %}
        {% endfor %}
        max(event_time) as last_event_at
    from {{ ref('fact_events') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
      and event_time <= {{ identity_knowledge_cutoff() }}
      and ingested_at <= {{ identity_knowledge_cutoff() }}
    group by customer_id
),
sessions as (
    select customer_id,
        sum(case when source_system = 'web' then 1 else 0 end) as web_session_count,
        sum(case when source_system = 'mobile' then 1 else 0 end) as mobile_session_count
    from {{ ref('fact_sessions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
      and session_end <= {{ identity_knowledge_cutoff() }}
      and latest_ingested_at <= {{ identity_knowledge_cutoff() }}
    group by customer_id
),
transactions as (
    select customer_id, count(*) as pos_line_count,
        count(distinct transaction_id) as pos_transaction_count,
        sum(quantity) as pos_units,
        cast(sum(line_amount) as number(38,2)) as synthetic_pos_amount,
        max(transaction_time) as last_pos_at
    from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
      and transaction_time <= {{ identity_knowledge_cutoff() }}
      and ingested_at <= {{ identity_knowledge_cutoff() }}
    group by customer_id
),
customer_keys as (
    select customer_id from profiles
    union
    select customer_id from events
    union
    select customer_id from sessions
    union
    select customer_id from transactions
)
select k.customer_id,
    {{ identity_knowledge_cutoff() }} as knowledge_cutoff,
    k.customer_id = sha2('unknown:customer', 256) as is_unknown,
    case when k.customer_id = sha2('unknown:customer', 256) then 'UNKNOWN'
         when p.customer_id is not null then 'CURRENT'
         else 'HISTORICAL_ACTIVITY' end as customer_status,
    p.anchor_source, p.anchor_is_synthetic, p.city, p.loyalty_tier,
    p.profile_source, p.is_synthetic_profile,
    {% for channel in ['web', 'mobile'] %}
    {% for kind in ['event','view','cart','purchase'] %}
    coalesce(e.{{ channel }}_{{ kind }}_count, 0) as {{ channel }}_{{ kind }}_count,
    {% endfor %}
    coalesce(s.{{ channel }}_session_count, 0) as {{ channel }}_session_count,
    {% endfor %}
    coalesce(t.pos_line_count, 0) as pos_line_count,
    coalesce(t.pos_transaction_count, 0) as pos_transaction_count,
    coalesce(t.pos_units, 0) as pos_units,
    cast(coalesce(t.synthetic_pos_amount, 0) as number(38,2)) as synthetic_pos_amount,
    case when e.last_event_at is null then t.last_pos_at
         when t.last_pos_at is null then e.last_event_at
         when e.last_event_at >= t.last_pos_at then e.last_event_at
         else t.last_pos_at end as last_activity_at
from customer_keys k
left join profiles p on k.customer_id = p.customer_id
left join events e on k.customer_id = e.customer_id
left join sessions s on k.customer_id = s.customer_id
left join transactions t on k.customer_id = t.customer_id
