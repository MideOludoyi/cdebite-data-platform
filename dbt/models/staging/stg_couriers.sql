-- Current version of each courier. Names and phone numbers are dropped.
with current_couriers as (
    {{ latest_version('couriers', 'courier_id', '_loaded_at desc, _batch_id desc') }}
)

select
    courier_id,
    initcap(trim(city)) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    created_at,
    _batch_id as batch_id,
    _loaded_at as loaded_at
from current_couriers
