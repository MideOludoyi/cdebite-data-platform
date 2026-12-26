-- Landing keeps every loaded version of an order. Keep the latest source
-- update, and the latest load when a replay carries the same update.
with ranked as (
    select
        *,
        row_number() over (
            partition by order_id
            order by updated_at desc, _loaded_at desc, _batch_id desc
        ) as version_rank
    from {{ source('landing', 'orders') }}
)

select
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    nullif(upper(trim(promo_code)), '') as promo_code,
    lower(trim(order_status)) as order_status,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    updated_at,
    _batch_id as batch_id,
    _loaded_at as loaded_at
from ranked
where version_rank = 1
