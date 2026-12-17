{{ config(materialized='table', schema='CORE') }}

with activity as (
    select business_key as transaction_line_key, transaction_id, line_id, source_occurrence_key,
        source_system, batch_id, contract_version, source_locator,
        source_file_sha256, source_record_ordinal, is_synthetic, ingested_at,
        transaction_time as activity_time, store_id, product_id, quantity, unit_price,
        {{ identity_knowledge_cutoff() }} as knowledge_cutoff
    from {{ ref('int_pos_transactions') }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
      and transaction_time <= {{ identity_knowledge_cutoff() }}
),

resolved as (
    {{ resolve_activity_dimensions('activity', include_store=true) }}
)

select transaction_line_key, transaction_id, line_id, source_occurrence_key,
    source_system, source_customer_id, customer_id, customer_sk, identity_status,
    product_id, product_sk, store_id, store_sk, channel_sk, date_key,
    activity_time as transaction_time, quantity, unit_price,
    cast(cast(quantity as number(19,0)) * cast(unit_price as number(18,2)) as number(38,2)) as line_amount,
    batch_id, contract_version, source_locator, source_file_sha256, source_record_ordinal,
    is_synthetic, ingested_at, knowledge_cutoff
from resolved
