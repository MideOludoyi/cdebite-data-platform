-- Latest snapshot of each marketing offer, with codes matching the orders' casing.
with latest_rows as (
    {{ latest_snapshot('marketing_campaigns_promos') }}
)

select
    trim(campaign_promo_id) as campaign_promo_id,
    trim(campaign_name) as campaign_name,
    upper(trim(promo_code)) as promo_code,
    lower(trim(discount_type)) as discount_type,
    cast(nullif(trim(discount_value), '') as decimal(10, 2)) as discount_value,
    cast(nullif(trim(min_order_subtotal), '') as decimal(10, 2)) as min_order_subtotal,
    cast(trim(start_date) as date) as start_date,
    cast(trim(end_date) as date) as end_date,
    initcap(trim(target_city)) as target_city,
    _row_number as sheet_row
from latest_rows
