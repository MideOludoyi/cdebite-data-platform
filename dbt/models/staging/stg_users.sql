-- Current version of each customer. The cleaned email stays in restricted
-- staging. Names and phone numbers are not needed downstream and are dropped.
with current_users as (
    {{ latest_version('users', 'user_id', 'updated_at desc, _loaded_at desc, _batch_id desc') }}
)

select
    user_id,
    lower(trim(email)) as email,
    initcap(trim(city)) as city,
    lower(trim(account_status)) as account_status,
    signup_at,
    updated_at,
    _batch_id as batch_id,
    _loaded_at as loaded_at
from current_users
