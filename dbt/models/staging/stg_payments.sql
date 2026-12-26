-- Current version of each payment attempt. A failed attempt and its retry are
-- separate payments for the same order.
with current_payments as (
    {{ latest_version('payments', 'payment_id', 'updated_at desc, _loaded_at desc, _batch_id desc') }}
)

select
    payment_id,
    order_id,
    lower(trim(payment_method)) as payment_method,
    lower(trim(payment_status)) as payment_status,
    amount,
    upper(trim(currency)) as currency,
    attempt_number,
    created_at,
    updated_at,
    _batch_id as batch_id,
    _loaded_at as loaded_at
from current_payments
