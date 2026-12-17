{{ config(materialized='table', schema='CORE') }}

with activity as (
    {% for model, session in [('int_web_events','user_session'), ('int_mobile_events','session_id')] %}
    select source_occurrence_key as event_key, source_occurrence_key,
        source_system, batch_id, contract_version, source_locator,
        source_file_sha256, source_record_ordinal, is_synthetic, ingested_at,
        event_time as activity_time, event_type, product_id, price as event_price,
        nullif(trim({{ session }}), '') as source_session_id,
        {{ identity_knowledge_cutoff() }} as knowledge_cutoff
    from {{ ref(model) }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
      and event_time <= {{ identity_knowledge_cutoff() }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

resolved as (
    {{ resolve_activity_dimensions('activity') }}
),

ownership as (
    select source_system, source_session_id,
        count(distinct source_customer_id) as distinct_owners,
        count(*) - count(source_customer_id) as missing_owners
    from resolved
    where source_session_id is not null
    group by source_system, source_session_id
),

classified as (
    select r.*, case
        when r.source_session_id is null then 'MISSING_SESSION'
        when o.distinct_owners <> 1 or o.missing_owners > 0 then 'AMBIGUOUS_SESSION'
        else 'VALID_SESSION' end as session_status
    from resolved r
    left join ownership o on r.source_system = o.source_system
        and r.source_session_id = o.source_session_id
)

select event_key, source_occurrence_key, source_system, source_customer_id,
    customer_id, customer_sk, identity_status, product_id, product_sk, channel_sk, date_key,
    source_session_id,
    case when session_status = 'VALID_SESSION'
        then sha2('session:v1:' || source_system || ':' || source_session_id, 256)
    end as session_key,
    session_status, activity_time as event_time, event_type, event_price, 1 as event_count,
    event_price = 0 as is_zero_price,
    batch_id, contract_version, source_locator, source_file_sha256, source_record_ordinal,
    is_synthetic, ingested_at, knowledge_cutoff
from classified
