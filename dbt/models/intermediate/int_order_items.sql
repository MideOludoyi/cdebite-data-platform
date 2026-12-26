-- One row per order summarising its lines.
select
    order_id,
    count(*) as item_lines,
    sum(quantity) as item_quantity,
    sum(line_total) as items_total
from {{ ref('stg_order_items') }}
group by order_id
