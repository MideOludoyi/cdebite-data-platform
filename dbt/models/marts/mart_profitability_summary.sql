-- Contribution by restaurant city and cuisine across delivered orders, with the
-- data gaps that limit it.
select
    restaurant_city,
    cuisine_type,
    count(*) as delivered_orders,
    sum(subtotal_amount) as gross_merchandise_value,
    sum(platform_revenue) as platform_revenue,
    sum(commission_revenue) as commission_revenue,
    sum(delivery_revenue) as delivery_revenue,
    sum(discount_cost) as discount_cost,
    sum(courier_cost) as courier_cost,
    sum(refund_cost) as refund_cost,
    sum(contribution) as contribution,
    round(sum(contribution) / count(*), 2) as contribution_per_order,
    round(100.0 * sum(contribution) / nullif(sum(subtotal_amount), 0), 1) as contribution_pct_of_gmv,
    sum(case when contribution < 0 then 1 else 0 end) as loss_making_orders,
    sum(case when missing_contract then 1 else 0 end) as orders_missing_contract,
    sum(case when outside_recorded_shift then 1 else 0 end) as orders_outside_recorded_shifts
from {{ ref('mart_order_economics') }}
where is_delivered
group by restaurant_city, cuisine_type
