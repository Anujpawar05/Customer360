{{ config(severity='error') }}

-- Independently evaluate all dimension starts, CRM mapping changes and
-- visible CRM version starts within each mapping.
with dimension as (
    select * from {{ ref('dim_customer') }} where not is_unknown
),

cutoff as (
    select min(knowledge_cutoff) as instant from {{ ref('dim_customer') }}
),

mapped as (
    select b.customer_id, b.source_customer_id as crm_customer_id, b.valid_from, b.valid_to
    from {{ ref('bridge_customer_identity') }} b cross join cutoff k
    where b.source_system = 'crm' and b.known_from <= k.instant
      and (b.known_to is null or k.instant < b.known_to)
),

versions as (
    select regexp_replace(v.crm_customer_id, '^[[:space:]]+|[[:space:]]+$', '') as crm_customer_id,
        v.customer_name, v.city, v.loyalty_tier, v.updated_at
    from {{ ref('int_crm_versions') }} v cross join cutoff k
    where v.ingested_at <= k.instant and v.updated_at <= k.instant and v.is_synthetic = true
),

points as (
    select customer_id, valid_from as instant from dimension
    union
    select customer_id, valid_from from mapped
    union
    select customer_id, valid_to from mapped where valid_to is not null
    union
    select m.customer_id, v.updated_at
    from mapped m inner join versions v on v.crm_customer_id = m.crm_customer_id
        and v.updated_at >= m.valid_from and (m.valid_to is null or v.updated_at < m.valid_to)
),

eligible as (
    select p.customer_id, p.instant, m.crm_customer_id,
        v.customer_name, v.city, v.loyalty_tier,
        row_number() over (
            partition by p.customer_id, p.instant order by v.updated_at desc
        ) as rn
    from points p
    inner join mapped m on m.customer_id = p.customer_id
        and m.valid_from <= p.instant and (m.valid_to is null or p.instant < m.valid_to)
    inner join versions v on v.crm_customer_id = m.crm_customer_id and v.updated_at <= p.instant
),

failures as (
    select p.customer_id, p.instant
    from points p
    left join eligible e on e.customer_id = p.customer_id and e.instant = p.instant and e.rn = 1
    left join dimension d on d.customer_id = p.customer_id and d.valid_from <= p.instant
        and (d.valid_to is null or p.instant < d.valid_to)
    where d.crm_customer_id is distinct from e.crm_customer_id
       or d.customer_name is distinct from e.customer_name
       or d.city is distinct from e.city
       or d.loyalty_tier is distinct from e.loyalty_tier
)

select 'CRM_PROFILE' as problem, count(*) as failures from failures having count(*) > 0
