-- One row per courier without personal contact details.
select
    courier_id,
    city,
    vehicle_type,
    cast(convert_timezone('UTC', 'Europe/Lisbon', created_at) as date) as joined_date
from {{ ref('stg_couriers') }}
