{{ config(severity='error') }}

select 'CUSTOMER_DIMENSION' as failure_source, customer_id
from {{ ref('dim_customer') }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
    or is_unknown is null
    or (not is_unknown and (valid_from is null or valid_from > knowledge_cutoff))
union all
select 'EVENT', customer_id
from {{ ref('fact_events') }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
    or event_time is null or event_time > knowledge_cutoff
    or ingested_at is null or ingested_at > knowledge_cutoff
    or source_system is null or source_system not in ('web', 'mobile')
    or event_type is null or event_type not in ('view', 'cart', 'purchase')
union all
select 'POS', customer_id
from {{ ref('fact_transactions') }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
    or transaction_time is null or transaction_time > knowledge_cutoff
    or ingested_at is null or ingested_at > knowledge_cutoff
    or quantity is null or quantity <= 0 or line_amount is null or line_amount < 0
    or transaction_id is null
