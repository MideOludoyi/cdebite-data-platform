-- One row per order summarising its payment attempts. A retry that succeeds
-- after a failure counts once as paid.
select
    order_id,
    count(*) as payment_attempts,
    sum(case when payment_status = 'failed' then 1 else 0 end) as failed_attempts,
    sum(case when payment_status = 'succeeded' then 1 else 0 end) as successful_payments,
    sum(case when payment_status = 'succeeded' then amount else 0 end) as paid_amount,
    max(case when payment_status = 'succeeded' then payment_method end) as paid_method,
    max(case when payment_status = 'succeeded' then updated_at end) as paid_at
from {{ ref('stg_payments') }}
group by order_id
