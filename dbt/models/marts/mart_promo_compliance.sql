-- Orders that used a promo code, checked against the campaign terms in the
-- marketing tracker: target city, minimum subtotal, dates and expected discount.
with checked as (
    select
        orders.promo_code,
        orders.discount_amount,
        promos.discount_type,
        promos.discount_value,
        promos.target_city,
        promos.target_city = 'All' or promos.target_city = orders.restaurant_city as city_eligible,
        orders.subtotal_amount >= promos.min_order_subtotal as meets_minimum,
        orders.order_date between promos.start_date and promos.end_date as within_dates,
        case promos.discount_type
            when 'percentage' then round(orders.subtotal_amount * promos.discount_value / 100, 2)
            when 'fixed_amount' then promos.discount_value
        end as expected_discount
    from {{ ref('fct_orders') }} as orders
    left join {{ ref('stg_promotions') }} as promos on promos.promo_code = orders.promo_code
    where orders.promo_code is not null
)

select
    promo_code,
    max(discount_type) as discount_type,
    max(discount_value) as discount_value,
    max(target_city) as target_city,
    count(*) as orders,
    sum(case when city_eligible then 0 else 1 end) as outside_target_city,
    sum(case when meets_minimum then 0 else 1 end) as below_minimum,
    sum(case when within_dates then 0 else 1 end) as outside_dates,
    sum(case when abs(discount_amount - expected_discount) <= 0.01 then 1 else 0 end)
        as discount_as_expected,
    sum(discount_amount) as actual_discount,
    sum(expected_discount) as expected_discount,
    sum(discount_amount - expected_discount) as excess_discount
from checked
group by promo_code
