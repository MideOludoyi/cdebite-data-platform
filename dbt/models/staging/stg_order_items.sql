-- Current version of each order line. Lines have no update time, so the latest
-- load wins.
with current_items as (
    {{ latest_version('order_items', 'order_item_id', '_loaded_at desc, _batch_id desc') }}
)

select
    order_item_id,
    order_id,
    trim(item_name) as item_name,
    initcap(trim(item_category)) as item_category,
    quantity,
    unit_price,
    line_total,
    created_at,
    _batch_id as batch_id,
    _loaded_at as loaded_at
from current_items
