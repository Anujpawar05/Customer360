{{ config(severity='error') }}

{% set windows = [('7d',7), ('30d',30), ('lifetime',none)] %}
with windows as (
    {% for period, days in windows %}
    select '{{ period }}' as period,
        {% if days is not none %}dateadd('day', -{{ days }}, {{ identity_knowledge_cutoff() }})
        {% else %}cast(null as timestamp_ntz(6)){% endif %} as lower_bound
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),
visible_events as (
    select * from {{ ref('fact_events') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and event_time < {{ identity_knowledge_cutoff() }}
        and ingested_at <= {{ identity_knowledge_cutoff() }}
),
visible_pos as (
    select * from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and transaction_time < {{ identity_knowledge_cutoff() }}
        and ingested_at <= {{ identity_knowledge_cutoff() }}
),
events as (
    select e.customer_id, e.source_system, w.period, count(*) as event_count,
        sum(case when event_type = 'view' then 1 else 0 end) as view_count,
        sum(case when event_type = 'cart' then 1 else 0 end) as cart_count,
        sum(case when event_type = 'purchase' then 1 else 0 end) as purchase_count
    from visible_events e cross join windows w
    where w.lower_bound is null or e.event_time >= w.lower_bound
    group by e.customer_id, e.source_system, w.period
),
session_owners as (
    select source_system, source_session_id, min(event_time) as first_at,
        max(event_time) as last_at
    from visible_events
    where source_session_id is not null and trim(source_session_id) <> ''
    group by source_system, source_session_id
    having count(distinct source_customer_id) = 1
        and count(source_customer_id) = count(*)
),
first_keys as (
    select o.source_system, o.source_session_id, o.last_at, min(e.event_key) as first_key
    from session_owners o inner join visible_events e
        on o.source_system = e.source_system and o.source_session_id = e.source_session_id
        and e.event_time = o.first_at
    group by o.source_system, o.source_session_id, o.last_at
),
sessions as (
    select e.customer_id, k.source_system, w.period, count(*) as session_count
    from first_keys k inner join visible_events e
        on k.first_key = e.event_key and k.source_system = e.source_system
        and k.source_session_id = e.source_session_id
    cross join windows w
    where w.lower_bound is null or k.last_at >= w.lower_bound
    group by e.customer_id, k.source_system, w.period
),
pos as (
    select p.customer_id, w.period, count(*) as pos_line,
        count(distinct p.transaction_id) as pos_transaction,
        sum(p.quantity) as pos_units, cast(sum(p.line_amount) as number(38,2)) as synthetic_pos_amount
    from visible_pos p cross join windows w
    where w.lower_bound is null or p.transaction_time >= w.lower_bound
    group by p.customer_id, w.period
),
activity as (
    select customer_id, event_time as activity_time, ingested_at, 'event' as kind
    from visible_events
    union all
    select customer_id, transaction_time, ingested_at, 'pos' from visible_pos
),
times as (
    select customer_id, max(activity_time) as last_activity_at,
        max(ingested_at) as latest_activity_ingested_at,
        max(case when kind = 'event' then activity_time end) as last_event_at,
        max(case when kind = 'pos' then activity_time end) as last_pos_at
    from activity group by customer_id
)
{% for period, days in windows %}
select f.customer_id, '{{ period }}' as mismatch
from {{ ref('mart_customer_features') }} f
{% for channel in ['web','mobile'] %}
left join events e_{{ channel }} on f.customer_id = e_{{ channel }}.customer_id
    and e_{{ channel }}.source_system = '{{ channel }}' and e_{{ channel }}.period = '{{ period }}'
left join sessions s_{{ channel }} on f.customer_id = s_{{ channel }}.customer_id
    and s_{{ channel }}.source_system = '{{ channel }}' and s_{{ channel }}.period = '{{ period }}'
{% endfor %}
left join pos p on f.customer_id = p.customer_id and p.period = '{{ period }}'
where
    {% for channel in ['web','mobile'] %}
    {% for kind in ['event','view','cart','purchase'] %}
    f.{{ channel }}_{{ kind }}_{{ period }} is distinct from coalesce(e_{{ channel }}.{{ kind }}_count, 0) or
    {% endfor %}
    f.{{ channel }}_session_{{ period }} is distinct from coalesce(s_{{ channel }}.session_count, 0) or
    {% endfor %}
    {% for field in ['pos_line','pos_transaction','pos_units','synthetic_pos_amount'] %}
    f.{{ field }}_{{ period }} is distinct from coalesce(p.{{ field }}, 0)
    {% if not loop.last %}or{% endif %}
    {% endfor %}
union all
{% endfor %}
select f.customer_id, 'timestamps'
from {{ ref('mart_customer_features') }} f
left join times t on f.customer_id = t.customer_id
where
    {% for field in ['last_activity_at','last_event_at','last_pos_at','latest_activity_ingested_at'] %}
    f.{{ field }} is distinct from t.{{ field }}
    {% if not loop.last %}or{% endif %}
    {% endfor %}
