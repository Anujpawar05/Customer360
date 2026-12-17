{% macro resolve_activity_dimensions(relation, include_store=false) %}
    select a.*, e.source_customer_id,
        coalesce(d.customer_id, sha2('unknown:customer', 256)) as customer_id,
        coalesce(d.customer_sk, sha2('unknown:customer', 256)) as customer_sk,
        case when d.customer_sk is null then 'UNRESOLVED'
             else b.match_status end as identity_status,
        coalesce(p.product_sk, sha2('unknown:product', 256)) as product_sk,
        coalesce(c.channel_sk, sha2('channel:unknown', 256)) as channel_sk,
        coalesce(dt.date_key, 0) as date_key
        {% if include_store %}
        , coalesce(st.store_sk, sha2('unknown:store', 256)) as store_sk
        {% endif %}
    from {{ relation }} a
    left join {{ ref('int_identity_evidence') }} e
        on e.source_system = a.source_system and e.source_occurrence_key = a.source_occurrence_key
    left join {{ ref('bridge_customer_identity') }} b
        on b.source_system = e.source_system and b.source_customer_id = e.source_customer_id
        and b.valid_from <= a.activity_time and (b.valid_to is null or a.activity_time < b.valid_to)
        and b.known_from <= a.knowledge_cutoff and (b.known_to is null or a.knowledge_cutoff < b.known_to)
    left join {{ ref('dim_customer') }} d
        on d.customer_id = b.customer_id and not d.is_unknown
        and d.valid_from <= a.activity_time and (d.valid_to is null or a.activity_time < d.valid_to)
        and d.knowledge_cutoff = a.knowledge_cutoff
    left join {{ ref('dim_product') }} p on p.product_id = a.product_id
    left join {{ ref('dim_channel') }} c on c.channel_name = a.source_system
    left join {{ ref('dim_date') }} dt on dt.date_key = cast(to_char(a.activity_time, 'YYYYMMDD') as number(8,0))
    {% if include_store %}
    left join {{ ref('dim_store') }} st on st.store_id = a.store_id
    {% endif %}
{% endmacro %}
