-- Contribution per order. CDEBite earns the restaurant's commission on the
-- subtotal and the delivery fee, and pays promo discounts, courier pay and
-- refunds. Assumptions: CDEBite funds every discount; only delivered orders earn
-- commission or incur courier pay, costed by the courier time each used; contract
-- end dates are inclusive.
with orders as (
    select * from {{ ref('fct_orders') }}
),

commission as (
    select * from {{ ref('int_order_commission') }}
),

courier as (
    select * from {{ ref('int_order_courier_cost') }}
),

refunds as (
    select * from {{ ref('int_order_refunds') }}
),

parts as (
    select
        orders.order_id,
        orders.order_date,
        orders.restaurant_city,
        orders.cuisine_type,
        orders.order_status,
        orders.is_delivered,
        orders.promo_code,
        orders.subtotal_amount,
        commission.contract_id,
        commission.commission_pct,
        courier.shift_id,
        courier.rate_basis,
        case
            when orders.is_delivered
                then round(orders.subtotal_amount * coalesce(commission.commission_pct, 0) / 100, 2)
            else 0
        end as commission_revenue,
        case when orders.is_delivered then orders.delivery_fee else 0 end as delivery_revenue,
        case when orders.is_delivered then orders.discount_amount else 0 end as discount_cost,
        coalesce(courier.courier_cost, 0) as courier_cost,
        coalesce(refunds.refunded_amount, 0) as refund_cost,
        coalesce(refunds.tickets, 0) as tickets,
        orders.is_delivered and commission.contract_id is null as missing_contract,
        orders.is_delivered and courier.shift_id is null as outside_recorded_shift,
        coalesce(commission.matching_contracts, 0) > 1 as ambiguous_contract
    from orders
    left join commission on commission.order_id = orders.order_id
    left join courier on courier.order_id = orders.order_id
    left join refunds on refunds.order_id = orders.order_id
)

select
    *,
    commission_revenue + delivery_revenue as platform_revenue,
    discount_cost + courier_cost + refund_cost as platform_cost,
    commission_revenue + delivery_revenue - discount_cost - courier_cost - refund_cost as contribution
from parts
