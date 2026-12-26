-- One row per order. Business dates and hours use Lisbon time. Preparation
-- runs from acceptance to pickup, so it includes any wait for the courier.
with orders as (
    select * from {{ ref('stg_orders') }}
),

payments as (
    select * from {{ ref('int_order_payments') }}
),

items as (
    select * from {{ ref('int_order_items') }}
),

restaurants as (
    select restaurant_id, city as restaurant_city, cuisine_type
    from {{ ref('stg_restaurants') }}
)

select
    orders.order_id,
    orders.user_id,
    orders.restaurant_id,
    orders.courier_id,
    restaurants.restaurant_city,
    restaurants.cuisine_type,
    orders.promo_code,
    orders.order_status,
    cast(convert_timezone('UTC', 'Europe/Lisbon', orders.placed_at) as date) as order_date,
    extract(hour from convert_timezone('UTC', 'Europe/Lisbon', orders.placed_at)) as order_hour,
    orders.promo_code is not null as used_promo,
    orders.order_status = 'delivered' as is_delivered,
    orders.order_status = 'cancelled' as is_cancelled,
    coalesce(payments.successful_payments, 0) > 0 as is_paid,
    coalesce(payments.payment_attempts, 0) > 1 as payment_retried,
    coalesce(payments.payment_attempts, 0) as payment_attempts,
    coalesce(payments.failed_attempts, 0) as failed_payment_attempts,
    coalesce(payments.paid_amount, 0) as paid_amount,
    payments.paid_method,
    items.item_lines,
    items.item_quantity,
    orders.subtotal_amount,
    orders.delivery_fee,
    orders.discount_amount,
    orders.total_amount,
    datediff(second, orders.placed_at, orders.preparing_at) / 60.0 as minutes_to_accept,
    datediff(second, orders.preparing_at, orders.picked_up_at) / 60.0 as preparation_minutes,
    datediff(second, orders.picked_up_at, orders.delivered_at) / 60.0 as transit_minutes,
    datediff(second, orders.placed_at, orders.delivered_at) / 60.0 as delivery_minutes,
    datediff(second, orders.placed_at, orders.cancelled_at) / 60.0 as minutes_to_cancel,
    row_number() over (
        partition by orders.user_id order by orders.placed_at, orders.order_id
    ) as user_order_number,
    count(*) over (
        partition by orders.user_id order by orders.placed_at, orders.order_id
        rows between 1 following and unbounded following
    ) as later_orders_by_user,
    orders.placed_at,
    orders.delivered_at,
    orders.cancelled_at,
    orders.batch_id,
    orders.loaded_at
from orders
left join payments on payments.order_id = orders.order_id
left join items on items.order_id = orders.order_id
left join restaurants on restaurants.restaurant_id = orders.restaurant_id
