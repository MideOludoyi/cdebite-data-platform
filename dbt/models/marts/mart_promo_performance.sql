-- One row per promo code, plus orders without a code for comparison. An order
-- counts as followed when the same customer places any later order. Orders near
-- the end of the loaded period have less time to be followed.
select
    coalesce(promo_code, '(none)') as promo_code,
    count(*) as orders,
    count(distinct user_id) as customers,
    sum(case when user_order_number = 1 then 1 else 0 end) as first_orders,
    sum(case when is_delivered then 1 else 0 end) as delivered_orders,
    sum(case when is_cancelled then 1 else 0 end) as cancelled_orders,
    sum(case when is_delivered then discount_amount else 0 end) as delivered_discounts,
    avg(subtotal_amount) as avg_subtotal,
    sum(case when later_orders_by_user > 0 then 1 else 0 end) as followed_orders,
    round(
        100.0 * sum(case when later_orders_by_user > 0 then 1 else 0 end) / count(*), 1
    ) as followed_pct
from {{ ref('fct_orders') }}
group by 1
