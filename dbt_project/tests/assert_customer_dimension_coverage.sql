{{ config(severity='error') }}

-- Compare the union of actual effective intervals with bridge coverage in both directions.
-- Include ends (including gaps) so a row that spans a retired identity also fails.
with versions as (
    select * from {{ ref('dim_customer') }} where not is_unknown
),

cutoff as (
    select min(knowledge_cutoff) as instant from {{ ref('dim_customer') }}
),

mapped as (
    select b.customer_id, b.valid_from, b.valid_to
    from {{ ref('bridge_customer_identity') }} b cross join cutoff k
    where b.known_from <= k.instant and (b.known_to is null or k.instant < b.known_to)
),

points as (
    {% for name in ['mapped', 'versions'] %}
    select customer_id, valid_from as instant from {{ name }}
    union
    select customer_id, valid_to from {{ name }} where valid_to is not null
    {% if not loop.last %}union{% endif %}
    {% endfor %}
),

bridge_hits as (
    select distinct p.customer_id, p.instant
    from points p
    inner join mapped b on b.customer_id = p.customer_id and p.instant >= b.valid_from
        and (b.valid_to is null or p.instant < b.valid_to)
),

dimension_hits as (
    select p.customer_id, p.instant, count(*) as matches
    from points p
    inner join versions d on d.customer_id = p.customer_id and p.instant >= d.valid_from
        and (d.valid_to is null or p.instant < d.valid_to)
    group by p.customer_id, p.instant
),

missing as (
    select customer_id, instant from bridge_hits
    except
    select customer_id, instant from dimension_hits where matches = 1
),

extra as (
    select customer_id, instant from dimension_hits
    except
    select customer_id, instant from bridge_hits
)

select 'MISSING_OR_MULTIPLE' as problem, count(*) as failures from missing having count(*) > 0
union all
select 'UNEXPECTED', count(*) from extra having count(*) > 0
