-- Current version of each restaurant.
with current_restaurants as (
    {{ latest_version('restaurants', 'restaurant_id', 'updated_at desc, _loaded_at desc, _batch_id desc') }}
)

select
    restaurant_id,
    trim(restaurant_name) as restaurant_name,
    trim(cuisine_type) as cuisine_type,
    initcap(trim(city)) as city,
    avg_prep_time_mins,
    is_active,
    created_at,
    updated_at,
    _batch_id as batch_id,
    _loaded_at as loaded_at
from current_restaurants
