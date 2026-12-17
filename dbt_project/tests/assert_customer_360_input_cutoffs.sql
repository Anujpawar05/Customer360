{{ config(severity='error') }}

{% set inputs = [
    ('dim_customer', 'not is_unknown and (valid_from is null or valid_from > ' ~ identity_knowledge_cutoff() ~ ')'),
    ('fact_events', 'event_time is null or event_time > ' ~ identity_knowledge_cutoff() ~ ' or ingested_at is null or ingested_at > ' ~ identity_knowledge_cutoff()),
    ('fact_transactions', 'transaction_time is null or transaction_time > ' ~ identity_knowledge_cutoff() ~ ' or ingested_at is null or ingested_at > ' ~ identity_knowledge_cutoff()),
    ('fact_sessions', 'session_end is null or session_end > ' ~ identity_knowledge_cutoff() ~ ' or latest_ingested_at is null or latest_ingested_at > ' ~ identity_knowledge_cutoff() ~ ' or session_start is null or session_start > session_end')
] %}
{% for model, invalid_time in inputs %}
select '{{ model }}' as model_name, customer_id
from {{ ref(model) }}
where knowledge_cutoff is distinct from {{ identity_knowledge_cutoff() }}
   or ({{ invalid_time }})
{% if not loop.last %}union all{% endif %}
{% endfor %}
