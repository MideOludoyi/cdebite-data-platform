-- Each status must carry exactly the milestones observed in the October profile.
select order_id
from {{ ref('stg_orders') }}
where placed_at is null
    or (order_status = 'placed' and (
        preparing_at is not null or courier_id is not null or picked_up_at is not null
        or delivered_at is not null or cancelled_at is not null))
    or (order_status = 'preparing' and (
        preparing_at is null or courier_id is null or picked_up_at is not null
        or delivered_at is not null or cancelled_at is not null))
    or (order_status = 'picked_up' and (
        picked_up_at is null or courier_id is null
        or delivered_at is not null or cancelled_at is not null))
    or (order_status = 'delivered' and (
        picked_up_at is null or delivered_at is null or cancelled_at is not null))
    or (order_status = 'cancelled' and (
        preparing_at is null or cancelled_at is null
        or picked_up_at is not null or delivered_at is not null))
