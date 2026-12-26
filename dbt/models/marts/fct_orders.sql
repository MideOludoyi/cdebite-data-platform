-- One row per order. Business dates and hours use Lisbon time. Preparation
-- runs from acceptance to pickup, so it includes any wait for the courier.
select
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    promo_code,
    order_status,
    cast(convert_timezone('UTC', 'Europe/Lisbon', placed_at) as date) as order_date,
    extract(hour from convert_timezone('UTC', 'Europe/Lisbon', placed_at)) as order_hour,
    promo_code is not null as used_promo,
    order_status = 'delivered' as is_delivered,
    order_status = 'cancelled' as is_cancelled,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    datediff(second, placed_at, preparing_at) / 60.0 as minutes_to_accept,
    datediff(second, preparing_at, picked_up_at) / 60.0 as preparation_minutes,
    datediff(second, picked_up_at, delivered_at) / 60.0 as transit_minutes,
    datediff(second, placed_at, delivered_at) / 60.0 as delivery_minutes,
    datediff(second, placed_at, cancelled_at) / 60.0 as minutes_to_cancel,
    row_number() over (
        partition by user_id order by placed_at, order_id
    ) as user_order_number,
    count(*) over (
        partition by user_id order by placed_at, order_id
        rows between 1 following and unbounded following
    ) as later_orders_by_user,
    placed_at,
    delivered_at,
    cancelled_at,
    batch_id,
    loaded_at
from {{ ref('stg_orders') }}
