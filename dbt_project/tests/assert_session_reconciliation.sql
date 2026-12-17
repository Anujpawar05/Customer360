{{ config(severity='error') }}

{% set fields = 'session_key, source_system, source_session_id, source_customer_id,
    customer_id, customer_sk, identity_status, channel_sk, date_key, session_start,
    session_end, event_count, view_count, cart_count, purchase_count,
    observed_duration_seconds, first_event_key, first_event_batch_id,
    is_synthetic, latest_ingested_at, knowledge_cutoff' %}

with events as (
    select * from {{ ref('fact_events') }}
    where session_status = 'VALID_SESSION'
),

summaries as (
    select session_key, min(event_time) as session_start, max(event_time) as session_end,
        sum(event_count) as event_count,
        sum(case when event_type = 'view' then event_count else 0 end) as view_count,
        sum(case when event_type = 'cart' then event_count else 0 end) as cart_count,
        sum(case when event_type = 'purchase' then event_count else 0 end) as purchase_count,
        max(ingested_at) as latest_ingested_at
    from events group by session_key
),

first_events as (
    select g.session_key, min(e.event_key) as event_key
    from summaries g inner join events e on g.session_key = e.session_key and g.session_start = e.event_time
    group by g.session_key
),

expected as (
    select g.session_key, e.source_system, e.source_session_id, e.source_customer_id,
        e.customer_id, e.customer_sk, e.identity_status, e.channel_sk, e.date_key,
        g.session_start, g.session_end, g.event_count, g.view_count, g.cart_count, g.purchase_count,
        cast(datediff('microsecond', g.session_start, g.session_end) / 1000000.0
             as number(38,6)) as observed_duration_seconds,
        e.event_key as first_event_key, e.batch_id as first_event_batch_id,
        e.is_synthetic, g.latest_ingested_at, e.knowledge_cutoff
    from summaries g inner join first_events f on g.session_key = f.session_key
    inner join events e on e.event_key = f.event_key
),

actual as (
    select {{ fields }} from {{ ref('fact_sessions') }}
),

missing as (
    select {{ fields }} from expected
    except select {{ fields }} from actual
),

extra as (
    select {{ fields }} from actual
    except select {{ fields }} from expected
)

select 'MISSING_SESSION' as problem, count(*) as failures from missing having count(*) > 0
union all
select 'UNEXPECTED_SESSION', count(*) from extra having count(*) > 0
union all
select 'SESSION_COUNT', count(*) from actual having count(*) <> (select count(*) from expected)
union all
select 'CUTOFF', count(*) from actual
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
having count(*) > 0
