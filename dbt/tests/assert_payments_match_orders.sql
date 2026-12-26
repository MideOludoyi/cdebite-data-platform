-- An order has at most one successful payment, and it collects the order total.
select order_id
from {{ ref('fct_orders') }}
where (is_paid and paid_amount <> total_amount)
    or order_id in (
        select order_id from {{ ref('int_order_payments') }} where successful_payments > 1
    )
