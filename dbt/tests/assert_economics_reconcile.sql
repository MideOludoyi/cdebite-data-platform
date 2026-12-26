-- The economics mart covers every order once and its contribution equals its
-- parts, and every delivered order has a courier cost at a known rate.
with facts as (
    select
        count(*) as fact_orders,
        sum(case when is_delivered then 1 else 0 end) as delivered_orders
    from {{ ref('fct_orders') }}
),

economics as (
    select
        count(*) as economics_orders,
        sum(
            contribution
            - (commission_revenue + delivery_revenue - discount_cost - courier_cost - refund_cost)
        ) as contribution_gap
    from {{ ref('mart_order_economics') }}
),

courier as (
    select
        count(*) as costed_orders,
        sum(case when hourly_rate is null then 1 else 0 end) as unpriced_orders
    from {{ ref('int_order_courier_cost') }}
)

select *
from facts
cross join economics
cross join courier
where fact_orders <> economics_orders
    or contribution_gap <> 0
    or costed_orders <> delivered_orders
    or unpriced_orders > 0
