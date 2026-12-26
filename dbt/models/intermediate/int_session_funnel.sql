-- One row per app session with the funnel steps it reached, in the app's order:
-- open, view a restaurant, add an item, start checkout, place an order.
select
    session_id,
    max(user_id) as user_id,
    max(device_platform) as device_platform,
    max(city) as city,
    min(event_timestamp) as session_started_at,
    max(case when event_name = 'app_opened' then 1 else 0 end) = 1 as opened_app,
    max(case when event_name = 'restaurant_viewed' then 1 else 0 end) = 1 as viewed_restaurant,
    max(case when event_name = 'item_added' then 1 else 0 end) = 1 as added_item,
    max(case when event_name = 'checkout_started' then 1 else 0 end) = 1 as started_checkout,
    max(case when event_name = 'order_placed' then 1 else 0 end) = 1 as placed_order,
    max(order_id) as order_id,
    max(promo_code) as promo_code,
    max(
        case
            when event_name = 'checkout_started'
                then cast(json_extract_path_text(event_properties, 'cart_value') as decimal(10, 2))
        end
    ) as checkout_cart_value,
    max(case when event_name = 'order_placed' then event_timestamp end) as ordered_at
from {{ ref('stg_app_events') }}
where session_id is not null
group by session_id
