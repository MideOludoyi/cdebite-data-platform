-- Delivery speed and cancellations by restaurant city, cuisine and Lisbon hour.
-- Separates restaurant preparation from courier transit to locate delays.
with orders as (
    select
        *,
        case when is_delivered then delivery_minutes end as delivered_minutes
    from {{ ref('fct_orders') }}
)

select
    restaurant_city,
    cuisine_type,
    order_hour,
    count(*) as orders,
    sum(case when is_delivered then 1 else 0 end) as delivered_orders,
    sum(case when is_cancelled then 1 else 0 end) as cancelled_orders,
    round(100.0 * sum(case when is_cancelled then 1 else 0 end) / count(*), 1) as cancelled_pct,
    avg(case when is_delivered then minutes_to_accept end) as avg_minutes_to_accept,
    avg(case when is_delivered then preparation_minutes end) as avg_preparation_minutes,
    avg(case when is_delivered then transit_minutes end) as avg_transit_minutes,
    -- Redshift requires every percentile in one query to sort by the same column.
    percentile_cont(0.5) within group (order by delivered_minutes) as median_delivery_minutes,
    percentile_cont(0.9) within group (order by delivered_minutes) as p90_delivery_minutes
from orders
group by restaurant_city, cuisine_type, order_hour
