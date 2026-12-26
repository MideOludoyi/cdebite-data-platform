-- One row per restaurant.
select
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    avg_prep_time_mins,
    is_active
from {{ ref('stg_restaurants') }}
