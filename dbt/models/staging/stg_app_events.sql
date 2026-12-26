-- One row per app event from the latest revision of each partition day. Names,
-- platforms and promo codes are normalised. Properties stay as text with a
-- validity flag, and models parse only the keys they need.
with ranked as (
    select
        *,
        dense_rank() over (
            partition by substring(_batch_id, 1, 8)
            order by cast(substring(_batch_id, 36, 10) as integer) desc
        ) as revision_rank
    from {{ source('landing', 'app_events') }}
),

current_events as (
    select
        *,
        row_number() over (partition by event_id order by _loaded_at desc) as event_rank
    from ranked
    where revision_rank = 1
)

select
    trim(event_id) as event_id,
    nullif(trim(session_id), '') as session_id,
    nullif(trim(user_id), '') as user_id,
    nullif(trim(order_id), '') as order_id,
    nullif(trim(restaurant_id), '') as restaurant_id,
    lower(trim(event_name)) as event_name,
    nullif(upper(trim(promo_code)), '') as promo_code,
    lower(trim(device_platform)) as device_platform,
    trim(app_version) as app_version,
    initcap(trim(city)) as city,
    event_properties,
    is_valid_json(event_properties) as has_valid_properties,
    event_timestamp,
    ingested_at,
    datediff(second, event_timestamp, ingested_at) as ingest_delay_seconds,
    _batch_id as batch_id
from current_events
where event_rank = 1
