{{ config(severity='error') }}

with eligible as (
    select customer_id
    from {{ ref('dim_customer') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
        and not is_unknown
        and valid_from <= {{ identity_knowledge_cutoff() }}
        and (valid_to is null or {{ identity_knowledge_cutoff() }} < valid_to)
),
missing as (
    select customer_id from eligible
    except
    select customer_id from {{ ref('mart_customer_features') }}
),
unexpected as (
    select customer_id from {{ ref('mart_customer_features') }}
    except
    select customer_id from eligible
)
select 'MISSING' as failure_type, customer_id from missing
union all
select 'UNEXPECTED', customer_id from unexpected
union all
select 'INVALID_TEMPORAL_METADATA', customer_id
from {{ ref('mart_customer_features') }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
    or feature_cutoff is distinct from knowledge_cutoff
    or feature_key is distinct from sha2('features:v1:' || customer_id || ':' ||
        to_char(feature_cutoff, 'YYYYMMDDHH24MISSFF6'), 256)
    or availability_basis is distinct from 'ACTUAL_INGESTION'
    or feature_version is distinct from '1.0'
    or last_event_at >= feature_cutoff or last_pos_at >= feature_cutoff
    or last_activity_at >= feature_cutoff
    or latest_activity_ingested_at > knowledge_cutoff
    or activity_recency_days is distinct from datediff('day', last_activity_at, feature_cutoff)
    or pos_recency_days is distinct from datediff('day', last_pos_at, feature_cutoff)
