-- Tickets per order and the money returned by settled ones. An order can have
-- several tickets.
select
    order_id,
    count(*) as tickets,
    sum(
        case
            when status in (
                {%- for status in var('refunded_statuses') %}'{{ status }}'{% if not loop.last %}, {% endif %}{% endfor -%}
            ) then refund_amount
            else 0
        end
    ) as refunded_amount
from {{ ref('stg_support_tickets') }}
group by order_id
