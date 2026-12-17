{{ config(severity='error') }}

{% set attrs = ['anchor_source','anchor_is_synthetic','crm_customer_id','customer_name',
                'city','loyalty_tier','profile_source','is_synthetic_profile','knowledge_cutoff'] %}
with slices as (
    select * from {{ ref('int_customer_profile_periods') }}
),

dim as (
    select * from {{ ref('dim_customer') }} where not is_unknown
),

bad_slices as (
    select s.customer_id, s.valid_from
    from slices s
    left join dim d on d.customer_id = s.customer_id
        and d.valid_from <= s.valid_from
        and (d.valid_to is null or (s.valid_to is not null and s.valid_to <= d.valid_to))
        {% for attr in attrs %}
        and d.{{ attr }} is not distinct from s.{{ attr }}
        {% endfor %}
    group by s.customer_id, s.valid_from
    having count(d.customer_sk) <> 1
),

bad_starts as (
    select d.customer_id, d.valid_from
    from dim d
    left join slices s on s.customer_id = d.customer_id and s.valid_from = d.valid_from
    group by d.customer_id, d.valid_from
    having count(s.customer_id) <> 1
)

select 'SLICE' as problem, count(*) as failures from bad_slices having count(*) > 0
union all
select 'DIM_START', count(*) from bad_starts having count(*) > 0
