-- One row per payment attempt, for payment reliability analysis.
select
    payment_id,
    order_id,
    payment_method,
    payment_status,
    payment_status = 'succeeded' as is_successful,
    attempt_number,
    attempt_number > 1 as is_retry,
    amount,
    currency,
    cast(convert_timezone('UTC', 'Europe/Lisbon', created_at) as date) as payment_date,
    created_at,
    updated_at
from {{ ref('stg_payments') }}
