{{ config(severity='error') }}

{% set lineage = 'source_occurrence_key, source_system, batch_id, contract_version, source_locator,
                  source_file_sha256, source_record_ordinal, is_synthetic, ingested_at' %}
with expected_events as (
    {% for model, session in [('int_web_events','user_session'), ('int_mobile_events','session_id')] %}
    select source_occurrence_key as event_key, {{ lineage }},
        event_time, event_type, product_id, price as event_price,
        nullif(trim({{ session }}), '') as source_session_id, 1 as event_count, price = 0 as is_zero_price
    from {{ ref(model) }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
      and event_time <= {{ identity_knowledge_cutoff() }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

actual_events as (
    select event_key, {{ lineage }}, event_time, event_type, product_id, event_price,
        source_session_id, event_count, is_zero_price
    from {{ ref('fact_events') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
),

expected_pos as (
    select business_key as transaction_line_key, transaction_id, line_id, {{ lineage }},
        transaction_time, product_id, store_id, quantity, unit_price,
        cast(cast(quantity as number(19,0)) * cast(unit_price as number(18,2)) as number(38,2)) as line_amount
    from {{ ref('int_pos_transactions') }}
    where ingested_at <= {{ identity_knowledge_cutoff() }}
      and transaction_time <= {{ identity_knowledge_cutoff() }}
),

actual_pos as (
    select transaction_line_key, transaction_id, line_id, {{ lineage }},
        transaction_time, product_id, store_id, quantity, unit_price, line_amount
    from {{ ref('fact_transactions') }}
    where knowledge_cutoff = {{ identity_knowledge_cutoff() }}
)

{% for src in ['events','pos'] %}
select '{{ src }}_MISSING' as problem, count(*) as failures from (
    select * from expected_{{ src }}
    except
    select * from actual_{{ src }}
) missing having count(*) > 0

union all

select '{{ src }}_EXTRA', count(*) from (
    select * from actual_{{ src }}
    except
    select * from expected_{{ src }}
) extra having count(*) > 0

union all
{% endfor %}

select 'EVENT_COUNT', count(*) from {{ ref('fact_events') }}
having count(*) <> (select count(*) from expected_events)

union all

select 'POS_COUNT', count(*) from {{ ref('fact_transactions') }}
having count(*) <> (select count(*) from expected_pos)
