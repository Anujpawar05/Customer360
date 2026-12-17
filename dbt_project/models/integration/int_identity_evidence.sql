{{ config(materialized='view', schema='INTEGRATION') }}

{# All web IDs are already NUMBER(19,0) in the integration inputs. #}
{% set inputs = [
    ('int_web_events',       'user_id',         'user_id',     'web_user_id', 'event_time'),
    ('int_pos_transactions', 'pos_customer_id', 'loyalty_id',  'loyalty_id',  'transaction_time'),
    ('int_mobile_events',    'app_user_id',     'email',       'email',       'event_time'),
    ('int_crm_versions',     'crm_customer_id', 'web_user_id', 'web_user_id', 'updated_at'),
    ('int_crm_versions',     'crm_customer_id', 'loyalty_id',  'loyalty_id',  'updated_at'),
    ('int_crm_versions',     'crm_customer_id', 'email',       'email',       'updated_at')
] %}

with observations as (
    {% for relation_name, identity, field, kind, observed in inputs %}
    select
        source_system,
        cast({{ identity }} as varchar) as original_id,
        '{{ kind }}' as evidence_type,
        cast({{ field }} as varchar) as original_value,
        {% if kind == 'web_user_id' %}
        {{ field }} between 1 and 9223372036854775807 as in_range,
        {% else %}
        true as in_range,
        {% endif %}
        {{ observed }} as observed_at,
        ingested_at,
        is_synthetic,
        contract_version,
        batch_id,
        source_locator,
        source_occurrence_key
    from {{ ref(relation_name) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

cleaned as (
    select
        *,
        {% for field, alias in [('original_id', 'clean_id'), ('original_value', 'clean_value')] %}
        nullif(nullif(
            regexp_replace({{ field }}, '^[[:space:]]+|[[:space:]]+$', ''),
            ''
        ), chr(92) || 'N') as {{ alias }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from observations
),

classified as (
    select
        *,
        case
            when clean_value is null then 'MISSING'
            when not in_range then 'INVALID'
            when evidence_type = 'email'
             and not regexp_like(lower(clean_value), '^[^@[:space:]]+@example[.]invalid$')
                then 'INVALID'
            else 'VALID'
        end as evidence_status
    from cleaned
)

select
    source_system,
    case
        when source_system <> 'web' or evidence_status = 'VALID' then clean_id
    end as source_customer_id,
    evidence_type,
    case
        when evidence_status <> 'VALID' then null
        when evidence_type = 'email' then lower(clean_value)
        else clean_value
    end as evidence_value,
    evidence_status,
    observed_at,
    ingested_at,
    is_synthetic,
    contract_version,
    batch_id,
    source_locator,
    source_occurrence_key
from classified
