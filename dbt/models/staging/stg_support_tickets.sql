-- Latest snapshot of each support ticket. Some order IDs were typed with a
-- leading "#" or in upper case; both are normalised so they join to orders.
with latest_rows as (
    {{ latest_snapshot('support_refunds_disputes') }}
)

select
    trim(ticket_id) as ticket_id,
    lower(ltrim(trim(order_id), '#')) as order_id,
    lower(trim(reason)) as reason,
    cast(nullif(trim(refund_amount), '') as decimal(10, 2)) as refund_amount,
    lower(trim(status)) as status,
    cast(trim(created_at) as timestamp) as created_local,
    trim(order_id) like '#%' as order_id_had_prefix,
    _row_number as sheet_row
from latest_rows
