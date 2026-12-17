{{ config(severity='error') }}

-- Compare only compatible semantics. Analytical marts are inclusive at K;
-- features exclude business events at K and reconstruct session ownership.
with customers as (
    select * from {{ ref('mart_customer_360') }}
),
segments as (
    select * from {{ ref('mart_customer_segments') }}
),
features as (
    select * from {{ ref('mart_customer_features') }}
)

select 'SEGMENT_COHORT_OR_METRICS' as failure_type, coalesce(c.customer_id, s.customer_id) as customer_id
from customers c
full outer join segments s on c.customer_id = s.customer_id
where (c.customer_id is null)
    or (c.is_unknown and s.customer_id is not null)
    or (not c.is_unknown and (
        s.customer_id is null
        or s.knowledge_cutoff is distinct from c.knowledge_cutoff
        or s.customer_status is distinct from c.customer_status
        or s.web_event_count is distinct from c.web_event_count
        or s.mobile_event_count is distinct from c.mobile_event_count
        or s.digital_cart_event_count is distinct from c.web_cart_count + c.mobile_cart_count
        or s.digital_purchase_event_count is distinct from c.web_purchase_count + c.mobile_purchase_count
        or s.pos_line_count is distinct from c.pos_line_count
        or s.pos_transaction_count is distinct from c.pos_transaction_count
        or s.synthetic_pos_amount is distinct from c.synthetic_pos_amount
        or s.last_activity_at is distinct from c.last_activity_at
    ))

union all

select 'FEATURE_COHORT_OR_METRICS', coalesce(c.customer_id, f.customer_id)
from customers c
full outer join features f on c.customer_id = f.customer_id
where c.customer_id is null
    or ((c.is_unknown or c.customer_status <> 'CURRENT') and f.customer_id is not null)
    or (not c.is_unknown and c.customer_status = 'CURRENT' and (
        f.customer_id is null
        or f.knowledge_cutoff is distinct from c.knowledge_cutoff
        or f.feature_cutoff is distinct from c.knowledge_cutoff
        {% for channel in ['web', 'mobile'] %}
        {% for kind in ['event', 'view', 'cart', 'purchase'] %}
        or f.{{ channel }}_{{ kind }}_lifetime > c.{{ channel }}_{{ kind }}_count
        {% endfor %}
        {% endfor %}
        or f.pos_line_lifetime > c.pos_line_count
        or f.pos_transaction_lifetime > c.pos_transaction_count
        or f.pos_units_lifetime > c.pos_units
        or f.synthetic_pos_amount_lifetime > c.synthetic_pos_amount
        or (f.last_activity_at is not null and
            (c.last_activity_at is null or f.last_activity_at > c.last_activity_at))
    ))

union all

select 'FEATURE_WINDOW_MONOTONICITY', customer_id
from features
where
    {% set fields = [
        'web_event', 'web_view', 'web_cart', 'web_purchase', 'web_session',
        'mobile_event', 'mobile_view', 'mobile_cart', 'mobile_purchase', 'mobile_session',
        'pos_line', 'pos_transaction', 'pos_units', 'synthetic_pos_amount'
    ] %}
    {% for field in fields %}
    {{ field }}_7d is null or {{ field }}_30d is null or {{ field }}_lifetime is null
    or {{ field }}_7d < 0 or {{ field }}_7d > {{ field }}_30d
    or {{ field }}_30d > {{ field }}_lifetime
    {% if not loop.last %}or{% endif %}
    {% endfor %}
