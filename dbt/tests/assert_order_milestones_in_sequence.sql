-- No milestone may come before the one it follows.
select order_id
from {{ ref('stg_orders') }}
where preparing_at < placed_at
    or picked_up_at < preparing_at
    or delivered_at < picked_up_at
    or cancelled_at < placed_at
