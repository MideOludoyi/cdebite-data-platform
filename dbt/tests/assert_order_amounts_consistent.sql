-- The total must equal subtotal plus delivery fee minus discount, amounts must
-- not be negative, and a discount must come with a promo code.
select order_id
from {{ ref('stg_orders') }}
where total_amount <> subtotal_amount + delivery_fee - discount_amount
    or subtotal_amount < 0
    or delivery_fee < 0
    or discount_amount < 0
    or (discount_amount > 0 and promo_code is null)
    or (discount_amount = 0 and promo_code is not null)
