-- Compare every observation field. Receipt time and file location can vary
-- when the same reading is sent again or appears in a later partition.
with readings as (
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
        min(received_at) as first_received_at,
        max(received_at) as last_received_at,
        count(received_at) as receipt_time_count,
        count(*) as source_row_count
    from {{ source('landing', 'driver_gps_pings') }}
    group by
        ping_id, courier_id, order_id, ping_timestamp, latitude, longitude,
        speed_kmh, heading_deg, accuracy_m, courier_status, battery_pct
),

checked as (
    select
        readings.*,
        count(*) over (partition by ping_id) as reading_versions
    from readings
)

select
    checked.*,
    case
        when nullif(trim(ping_id), '') is null then 'missing_ping_id'
        when reading_versions > 1 then 'conflicting_readings'
        when ping_timestamp is null or receipt_time_count < source_row_count
            then 'missing_timestamp'
    end as rejection_reason
from checked
