{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='identity_version_key',
    merge_update_columns=['known_to'],
    on_schema_change='fail',
    full_refresh=false,
    schema='INTEGRATION'
) }}

{% set fields = 'source_system, source_customer_id, customer_id, owner_crm_id,
    match_status, match_rule, evidence_ref, batch_id, is_synthetic,
    valid_from, valid_to, rule_version' %}

with desired as (
    select {{ fields }}, knowledge_cutoff
    from {{ ref('int_identity_assignments') }}
),

invalid as (
    select source_system, source_customer_id, valid_from
    from desired
    group by source_system, source_customer_id, valid_from
    having count(*) <> 1 or source_customer_id is null or valid_from is null
        or count(customer_id) <> 1 or count(knowledge_cutoff) <> 1
        or min(knowledge_cutoff) <> {{ identity_knowledge_cutoff() }}
        or min(knowledge_cutoff) < valid_from or min(valid_to) <= valid_from
        or min(match_rule) = 'OWNER_UNVERIFIED'
),

{% if is_incremental() %}
open_rows as (
    select * from {{ this }} where known_to is null
),

added as (
    select {{ fields }} from desired
    except
    select {{ fields }} from open_rows
),

removed as (
    select {{ fields }} from open_rows
    except
    select {{ fields }} from desired
),

changed as (
    select source_system, source_customer_id from added
    union
    select source_system, source_customer_id from removed
),

-- No silent deletion, owner replacement or automatic release of a past dispute.
past as (
    select source_system, source_customer_id,
        min(valid_from) as initial_at,
        min(case when match_status = 'CONFLICT' then valid_from end) as freeze_at,
        min(owner_crm_id) as prior_owner
    from {{ this }}
    group by source_system, source_customer_id
),

review as (
    select p.source_system, p.source_customer_id
    from past p
    left join desired d on p.source_system = d.source_system
        and p.source_customer_id = d.source_customer_id
    group by p.source_system, p.source_customer_id, p.initial_at, p.freeze_at, p.prior_owner
    having count(d.valid_from) = 0 or min(d.valid_from) > p.initial_at
        or (p.prior_owner is not null and (
            min(d.owner_crm_id) <> p.prior_owner or max(d.owner_crm_id) <> p.prior_owner
        ))
        or (p.freeze_at is not null and
            sum(case when d.match_status = 'CONFLICT'
                      and d.valid_from <= p.freeze_at then 1 else 0 end) = 0)
),
{% endif %}

eligible as (
    select {{ identity_knowledge_cutoff() }} as cutoff
    where not exists (select 1 from invalid)
    {% if is_incremental() %}
      and not exists (select 1 from review)
      and not exists (
          select 1 from {{ this }}
          where known_from >= {{ identity_knowledge_cutoff() }}
      )
    {% endif %}
),

new_rows as (
    select d.* from desired d
    {% if is_incremental() %}
    inner join changed c on c.source_system = d.source_system
        and c.source_customer_id = d.source_customer_id
    {% endif %}
    inner join eligible g on g.cutoff = d.knowledge_cutoff
)

select
    sha2('identity:v1:' || source_system || ':' ||
          to_char(valid_from, 'YYYYMMDDHH24MISSFF6') || ':' ||
          to_char(knowledge_cutoff, 'YYYYMMDDHH24MISSFF6') || ':' ||
          source_customer_id, 256) as identity_version_key,
    {{ fields }}, knowledge_cutoff as known_from, cast(null as timestamp_ntz(6)) as known_to
from new_rows

{% if is_incremental() %}
union all
select identity_version_key, {{ fields }}, known_from, g.cutoff as known_to
from open_rows o
cross join eligible g
where exists (
    select 1 from changed c
    where c.source_system = o.source_system and c.source_customer_id = o.source_customer_id
)
{% endif %}
