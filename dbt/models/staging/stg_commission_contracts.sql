-- Latest snapshot of each restaurant contract. The source spells the tracker
-- "restuarant"; the warehouse uses the corrected name.
with latest_rows as (
    {{ latest_snapshot('restaurant_commission_contracts') }}
)

select
    trim(contract_id) as contract_id,
    trim(restaurant_id) as restaurant_id,
    trim(restaurant_name) as restaurant_name,
    cast(nullif(trim(commission_pct), '') as decimal(5, 2)) as commission_pct,
    cast(nullif(trim(onboarding_fee), '') as decimal(10, 2)) as onboarding_fee,
    cast(trim(effective_from) as date) as effective_from,
    cast(trim(effective_to) as date) as effective_to,
    _row_number as sheet_row
from latest_rows
