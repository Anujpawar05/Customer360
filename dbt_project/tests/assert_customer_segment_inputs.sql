{{ config(severity='error') }}

select 'MART' as failure_source, customer_id
from {{ ref('mart_customer_360') }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
    or is_unknown is null
    or last_activity_at > knowledge_cutoff
    or (not is_unknown and (
        customer_status is null
        or customer_status not in ('CURRENT', 'HISTORICAL_ACTIVITY')
        or web_event_count is null or web_event_count < 0
        or mobile_event_count is null or mobile_event_count < 0
        or web_cart_count is null or web_cart_count < 0
        or mobile_cart_count is null or mobile_cart_count < 0
        or web_purchase_count is null or web_purchase_count < 0
        or mobile_purchase_count is null or mobile_purchase_count < 0
        or pos_line_count is null or pos_line_count < 0
        or pos_transaction_count is null or pos_transaction_count < 0
        or pos_transaction_count > pos_line_count
        or (pos_line_count > 0 and pos_transaction_count = 0)
        or synthetic_pos_amount is null or synthetic_pos_amount < 0
        or web_cart_count + web_purchase_count > web_event_count
        or mobile_cart_count + mobile_purchase_count > mobile_event_count
        or ((web_event_count + mobile_event_count + pos_line_count = 0)
            is distinct from (last_activity_at is null))
    ))
union all
select 'POS', customer_id
from {{ ref('fact_transactions') }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
    or transaction_time is null or transaction_time > knowledge_cutoff
    or ingested_at is null or ingested_at > knowledge_cutoff
