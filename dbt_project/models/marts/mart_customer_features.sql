{{ config(materialized='table', schema='MARTS') }}

{% if execute and var('identity_knowledge_cutoff_utc', none) is none %}
    {{ exceptions.raise_compiler_error('An explicit identity_knowledge_cutoff_utc is required for features') }}
{% endif %}
{% set windows = [('7d', 7), ('30d', 30), ('lifetime', none)] %}

with customers as (
    select customer_id
    from {{ ref('dim_customer') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and not is_unknown
        and valid_from <= {{ identity_knowledge_cutoff() }}
        and (valid_to is null or {{ identity_knowledge_cutoff() }} < valid_to)
),
visible_events as (
    select *
    from {{ ref('fact_events') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and event_time < {{ identity_knowledge_cutoff() }}
        and ingested_at <= {{ identity_knowledge_cutoff() }}
),
events as (
    select customer_id,
        {% for channel in ['web','mobile'] %}
        {% for period, days in windows %}
        {% for kind in ['event','view','cart','purchase'] %}
        sum(case when source_system = '{{ channel }}'
            {% if kind != 'event' %}and event_type = '{{ kind }}'{% endif %}
            {% if days is not none %}and event_time >= dateadd('day', -{{ days }}, {{ identity_knowledge_cutoff() }}){% endif %}
            then 1 else 0 end) as {{ channel }}_{{ kind }}_{{ period }},
        {% endfor %}
        {% endfor %}
        {% endfor %}
        max(event_time) as last_event_at, max(ingested_at) as last_event_ingested_at
    from visible_events
    group by customer_id
),
-- Re-evaluate ownership on the strictly pre-cutoff event cohort.
-- Existing session classifications include events exactly at the knowledge cutoff.
session_candidates as (
    select source_system, source_session_id, max(event_time) as last_event_at
    from visible_events
    where source_session_id is not null and trim(source_session_id) <> ''
    group by source_system, source_session_id
    having count(distinct source_customer_id) = 1
       and count(*) = count(source_customer_id)
),
session_ranked as (
    select e.customer_id, e.source_system, c.last_event_at,
        row_number() over (
            partition by e.source_system, e.source_session_id
            order by e.event_time, e.event_key
        ) as first_rank
    from visible_events e
    inner join session_candidates c
        on e.source_system = c.source_system and e.source_session_id = c.source_session_id
),
sessions as (
    select customer_id,
        {% for channel in ['web','mobile'] %}
        {% for period, days in windows %}
        sum(case when source_system = '{{ channel }}'
            {% if days is not none %}and last_event_at >= dateadd('day', -{{ days }}, {{ identity_knowledge_cutoff() }}){% endif %}
            then 1 else 0 end) as {{ channel }}_session_{{ period }}
        {% if not (loop.last and channel == 'mobile') %},{% endif %}
        {% endfor %}
        {% endfor %}
    from session_ranked
    where first_rank = 1
    group by customer_id
),
transactions as (
    select customer_id,
        {% for period, days in windows %}
        {% set condition = "transaction_time >= dateadd('day', -" ~ days ~ ", " ~ identity_knowledge_cutoff() ~ ")" if days is not none else '1=1' %}
        sum(case when {{ condition }} then 1 else 0 end) as pos_line_{{ period }},
        count(distinct case when {{ condition }} then transaction_id end) as pos_transaction_{{ period }},
        sum(case when {{ condition }} then quantity else 0 end) as pos_units_{{ period }},
        cast(sum(case when {{ condition }} then line_amount else 0 end) as number(38,2)) as synthetic_pos_amount_{{ period }},
        {% endfor %}
        max(transaction_time) as last_pos_at, max(ingested_at) as last_pos_ingested_at
    from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and transaction_time < {{ identity_knowledge_cutoff() }}
        and ingested_at <= {{ identity_knowledge_cutoff() }}
    group by customer_id
),
last_times as (
    select c.customer_id,
        e.last_event_at, p.last_pos_at,
        case when e.last_event_at is null then p.last_pos_at
             when p.last_pos_at is null then e.last_event_at
             when e.last_event_at >= p.last_pos_at then e.last_event_at
             else p.last_pos_at end as last_activity_at,
        case when e.last_event_ingested_at is null then p.last_pos_ingested_at
             when p.last_pos_ingested_at is null then e.last_event_ingested_at
             when e.last_event_ingested_at >= p.last_pos_ingested_at then e.last_event_ingested_at
             else p.last_pos_ingested_at end as latest_activity_ingested_at
    from customers c
    left join events e on c.customer_id = e.customer_id
    left join transactions p on c.customer_id = p.customer_id
)
select sha2('features:v1:' || c.customer_id || ':' ||
    to_char({{ identity_knowledge_cutoff() }}, 'YYYYMMDDHH24MISSFF6'), 256) as feature_key,
    c.customer_id,
    {{ identity_knowledge_cutoff() }} as feature_cutoff,
    {{ identity_knowledge_cutoff() }} as knowledge_cutoff,
    'ACTUAL_INGESTION' as availability_basis,
    '1.0' as feature_version,
    {% for channel in ['web','mobile'] %}
    {% for period, days in windows %}
    {% for kind in ['event','view','cart','purchase'] %}
    coalesce(e.{{ channel }}_{{ kind }}_{{ period }}, 0) as {{ channel }}_{{ kind }}_{{ period }},
    {% endfor %}
    coalesce(s.{{ channel }}_session_{{ period }}, 0) as {{ channel }}_session_{{ period }},
    {% endfor %}
    {% endfor %}
    {% for period, days in windows %}
    {% for kind in ['pos_line','pos_transaction','pos_units'] %}
    coalesce(p.{{ kind }}_{{ period }}, 0) as {{ kind }}_{{ period }},
    {% endfor %}
    cast(coalesce(p.synthetic_pos_amount_{{ period }}, 0) as number(38,2)) as synthetic_pos_amount_{{ period }},
    {% endfor %}
    t.last_event_at, t.last_pos_at, t.last_activity_at, t.latest_activity_ingested_at,
    datediff('day', t.last_activity_at, {{ identity_knowledge_cutoff() }}) as activity_recency_days,
    datediff('day', t.last_pos_at, {{ identity_knowledge_cutoff() }}) as pos_recency_days
from customers c
left join events e on c.customer_id = e.customer_id
left join transactions p on c.customer_id = p.customer_id
left join sessions s on c.customer_id = s.customer_id
inner join last_times t on c.customer_id = t.customer_id
