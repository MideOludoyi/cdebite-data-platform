-- One row per customer without personal contact details. Built from staging so
-- the order fact can test its customer keys against it.
with orders as (
    select
        user_id,
        count(*) as orders,
        sum(case when order_status = 'delivered' then 1 else 0 end) as delivered_orders,
        min(cast(convert_timezone('UTC', 'Europe/Lisbon', placed_at) as date)) as first_order_date,
        max(cast(convert_timezone('UTC', 'Europe/Lisbon', placed_at) as date)) as last_order_date
    from {{ ref('stg_orders') }}
    group by user_id
)

select
    users.user_id,
    users.city,
    users.account_status,
    cast(convert_timezone('UTC', 'Europe/Lisbon', users.signup_at) as date) as signup_date,
    coalesce(orders.orders, 0) as orders,
    coalesce(orders.delivered_orders, 0) as delivered_orders,
    orders.first_order_date,
    orders.last_order_date
from {{ ref('stg_users') }} as users
left join orders on orders.user_id = users.user_id
