{{ config(materialized='table', schema='CORE') }}

with ranked as (
    select *, row_number() over (
        partition by session_key order by event_time, event_key
    ) as start_rank
    from {{ ref('fact_events') }}
    where session_status = 'VALID_SESSION'
      and knowledge_cutoff = {{ identity_knowledge_cutoff() }}
),

aggregated as (
    select session_key, min(event_time) as session_start, max(event_time) as session_end,
        count(*) as event_count,
        sum(case when event_type = 'view' then 1 else 0 end) as view_count,
        sum(case when event_type = 'cart' then 1 else 0 end) as cart_count,
        sum(case when event_type = 'purchase' then 1 else 0 end) as purchase_count,
        max(ingested_at) as latest_ingested_at
    from ranked
    group by session_key
)

select g.session_key, s.source_system, s.source_session_id, s.source_customer_id,
    s.customer_id, s.customer_sk, s.identity_status, s.channel_sk, s.date_key,
    g.session_start, g.session_end, g.event_count, g.view_count, g.cart_count, g.purchase_count,
    cast(datediff('microsecond', g.session_start, g.session_end) / 1000000.0
         as number(38,6)) as observed_duration_seconds,
    s.event_key as first_event_key, s.batch_id as first_event_batch_id,
    s.is_synthetic, g.latest_ingested_at, s.knowledge_cutoff
from aggregated g
inner join ranked s on s.session_key = g.session_key and s.start_rank = 1
