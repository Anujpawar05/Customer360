{{ config(severity='error') }}

with history as (
    select *,
        lead(valid_from) over (
            partition by source_system, source_customer_id, known_from order by valid_from
        ) as next_start
    from {{ ref('bridge_customer_identity') }}
),

generations as (
    select source_system, source_customer_id, known_from,
        count(*) as n, count(known_to) as closed_n,
        min(known_to) as first_end, max(known_to) as last_end,
        lead(known_from) over (
            partition by source_system, source_customer_id order by known_from
        ) as next_generation
    from history
    group by source_system, source_customer_id, known_from
)

select 'EFFECTIVE' as problem, count(*) as failures
from history
where valid_to is distinct from next_start
   or valid_from >= valid_to or valid_from > known_from or valid_to > known_from
   or known_from >= known_to
   or identity_version_key is distinct from sha2('identity:v1:' || source_system || ':' ||
         to_char(valid_from, 'YYYYMMDDHH24MISSFF6') || ':' ||
         to_char(known_from, 'YYYYMMDDHH24MISSFF6') || ':' || source_customer_id, 256)
having count(*) > 0

union all

select 'KNOWLEDGE', count(*)
from generations
where closed_n not in (0, n) or first_end is distinct from last_end
   or last_end is distinct from next_generation
having count(*) > 0
