{{ config(severity='error') }}

with event_counts as (
    select customer_id, source_system, count(*) as event_count,
        sum(case when event_type = 'view' then 1 else 0 end) as view_count,
        sum(case when event_type = 'cart' then 1 else 0 end) as cart_count,
        sum(case when event_type = 'purchase' then 1 else 0 end) as purchase_count,
        max(event_time) as last_event_at
    from {{ ref('fact_events') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
    group by customer_id, source_system
),
session_counts as (
    select customer_id, source_system, count(*) as session_count
    from {{ ref('fact_sessions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
    group by customer_id, source_system
),
pos_counts as (
    select customer_id, count(*) as pos_line_count,
        count(distinct transaction_id) as pos_transaction_count,
        sum(quantity) as pos_units,
        cast(sum(line_amount) as number(38,2)) as synthetic_pos_amount,
        max(transaction_time) as last_pos_at
    from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
    group by customer_id
),
activity_times as (
    select customer_id, last_event_at as activity_time from event_counts
    union all
    select customer_id, last_pos_at from pos_counts
),
last_activity as (
    select customer_id, max(activity_time) as last_activity_at
    from activity_times
    group by customer_id
)
select m.customer_id
from {{ ref('mart_customer_360') }} m
{% for channel in ['web', 'mobile'] %}
left join event_counts e_{{ channel }} on m.customer_id = e_{{ channel }}.customer_id
    and e_{{ channel }}.source_system = '{{ channel }}'
left join session_counts s_{{ channel }} on m.customer_id = s_{{ channel }}.customer_id
    and s_{{ channel }}.source_system = '{{ channel }}'
{% endfor %}
left join pos_counts p on m.customer_id = p.customer_id
left join last_activity a on m.customer_id = a.customer_id
where
{% for channel in ['web', 'mobile'] %}
    {% for kind in ['event','view','cart','purchase'] %}
    m.{{ channel }}_{{ kind }}_count is distinct from coalesce(e_{{ channel }}.{{ kind }}_count, 0) or
    {% endfor %}
    m.{{ channel }}_session_count is distinct from coalesce(s_{{ channel }}.session_count, 0) or
{% endfor %}
{% for field in ['pos_line_count','pos_transaction_count','pos_units','synthetic_pos_amount'] %}
    m.{{ field }} is distinct from coalesce(p.{{ field }}, 0) or
{% endfor %}
    m.last_activity_at is distinct from a.last_activity_at
