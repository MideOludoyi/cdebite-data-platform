-- Every line multiplies out, and every order's lines add up to its subtotal.
select order_id
from {{ ref('stg_order_items') }}
where line_total <> quantity * unit_price
union all
select orders.order_id
from {{ ref('stg_orders') }} as orders
left join {{ ref('int_order_items') }} as items on items.order_id = orders.order_id
where items.items_total is null or items.items_total <> orders.subtotal_amount
