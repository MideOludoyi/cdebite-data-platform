-- Every GPS receipt from the latest revision of each partition day. A late file
-- publishes a new revision of its day, which replaces the earlier one. Feed batch
-- IDs start with the day (characters 1 to 8) and end with the revision after "_r".
with ranked as (
    select
        *,
        dense_rank() over (
            partition by substring(_batch_id, 1, 8)
            order by cast(substring(_batch_id, 36, 10) as integer) desc
        ) as revision_rank
    from {{ source('landing', 'driver_gps_pings') }}
)

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    received_at,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct,
    _batch_id as batch_id
from ranked
where revision_rank = 1
