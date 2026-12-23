select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct,
    first_received_at,
    last_received_at,
    source_row_count,
    source_row_count - 1 as repeat_count
from {{ ref('stg_gps_readings') }}
where rejection_reason is null
