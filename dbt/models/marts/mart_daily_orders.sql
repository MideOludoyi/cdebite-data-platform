-- Daily volume, delivered revenue and delivery times by Lisbon business date.
-- Money and timings cover delivered orders only.
with orders as (
    select
        *,
        case when is_delivered then delivery_minutes end as delivered_minutes
    from {{ ref('fct_orders') }}
)

select
    order_date,
    count(*) as orders,
    sum(case when is_delivered then 1 else 0 end) as delivered_orders,
    sum(case when is_cancelled then 1 else 0 end) as cancelled_orders,
    sum(case when used_promo then 1 else 0 end) as promo_orders,
    sum(case when is_delivered then subtotal_amount else 0 end) as delivered_subtotal,
    sum(case when is_delivered then delivery_fee else 0 end) as delivered_delivery_fees,
    sum(case when is_delivered then discount_amount else 0 end) as delivered_discounts,
    sum(case when is_delivered then total_amount else 0 end) as delivered_total,
    avg(case when is_delivered then preparation_minutes end) as avg_preparation_minutes,
    avg(case when is_delivered then transit_minutes end) as avg_transit_minutes,
    -- Redshift requires every percentile in one query to sort by the same column.
    percentile_cont(0.5) within group (order by delivered_minutes) as median_delivery_minutes,
    percentile_cont(0.9) within group (order by delivered_minutes) as p90_delivery_minutes
from orders
group by order_date
