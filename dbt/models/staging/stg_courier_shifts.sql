-- Latest snapshot of each courier shift. Times are wall-clock values as typed in
-- the tracker; some hours have one digit. Rates become decimals.
with latest_rows as (
    {{ latest_snapshot('courier_shifts_incentives') }}
)

select
    trim(shift_id) as shift_id,
    trim(courier_id) as courier_id,
    initcap(trim(city)) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    cast(trim(shift_start_ts) as timestamp) as shift_start_local,
    cast(trim(shift_end_ts) as timestamp) as shift_end_local,
    cast(nullif(trim(base_hourly_rate), '') as decimal(10, 2)) as base_hourly_rate,
    cast(nullif(trim(peak_bonus_per_order), '') as decimal(10, 2)) as peak_bonus_per_order,
    _row_number as sheet_row
from latest_rows
