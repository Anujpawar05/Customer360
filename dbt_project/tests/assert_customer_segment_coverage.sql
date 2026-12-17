{{ config(severity='error') }}

with eligible as (
    select customer_id, knowledge_cutoff
    from {{ ref('mart_customer_360') }}
    where not is_unknown and knowledge_cutoff = {{ identity_knowledge_cutoff() }}
),
missing as (
    select customer_id, knowledge_cutoff from eligible
    except
    select customer_id, knowledge_cutoff from {{ ref('mart_customer_segments') }}
),
unexpected as (
    select customer_id, knowledge_cutoff from {{ ref('mart_customer_segments') }}
    except
    select customer_id, knowledge_cutoff from eligible
)
select 'MISSING' as failure_type, customer_id, knowledge_cutoff from missing
union all
select 'UNEXPECTED', customer_id, knowledge_cutoff from unexpected
