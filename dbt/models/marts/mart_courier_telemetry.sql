-- GPS telemetry by courier city and vehicle. Arrival delay is how long a reading
-- took to reach the platform. Coordinates never leave the restricted models.
with pings as (
    select
        pings.courier_id,
        pings.speed_kmh,
        pings.accuracy_m,
        pings.repeat_count,
        datediff(second, pings.ping_timestamp, pings.first_received_at) as arrival_delay_s,
        couriers.city,
        couriers.vehicle_type
    from {{ ref('int_gps_pings') }} as pings
    left join {{ ref('stg_couriers') }} as couriers
        on couriers.courier_id = pings.courier_id
)

select
    city,
    vehicle_type,
    count(*) as pings,
    count(distinct courier_id) as couriers,
    avg(speed_kmh) as avg_speed_kmh,
    avg(accuracy_m) as avg_accuracy_m,
    avg(arrival_delay_s) as avg_arrival_delay_s,
    max(arrival_delay_s) as max_arrival_delay_s,
    sum(repeat_count) as extra_receipts
from pings
group by city, vehicle_type
