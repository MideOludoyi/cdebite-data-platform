-- Each staging model keeps exactly one row per distinct landed key.
{% set keys = {
    'couriers': 'courier_id',
    'order_items': 'order_item_id',
    'payments': 'payment_id',
    'restaurants': 'restaurant_id',
    'users': 'user_id',
} %}
{% for table, key in keys.items() %}
select '{{ table }}' as source_table, landed, staged
from (select count(distinct {{ key }}) as landed from {{ source('landing', table) }}) as landed_keys
cross join (select count(*) as staged from {{ ref('stg_' ~ table) }}) as staged_rows
where landed <> staged
{% if not loop.last %}union all{% endif %}
{% endfor %}
