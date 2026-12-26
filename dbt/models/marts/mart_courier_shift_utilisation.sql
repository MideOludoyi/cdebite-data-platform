-- Recorded shift pay against the delivery time it covered, by city and vehicle.
-- Idle pay is paid shift time no delivery used, a cost no order absorbs.
with shifts as (
    select
        shift_id,
        city,
        vehicle_type,
        datediff(second, shift_start_local, shift_end_local) / 3600.0 as shift_hours,
        datediff(second, shift_start_local, shift_end_local) / 3600.0 * base_hourly_rate as shift_pay
    from {{ ref('stg_courier_shifts') }}
),

covered as (
    select shift_id, count(*) as orders, sum(time_pay) as used_pay, sum(order_bonus) as bonuses
    from {{ ref('int_order_courier_cost') }}
    where shift_id is not null
    group by shift_id
)

select
    shifts.city,
    shifts.vehicle_type,
    count(*) as shifts,
    sum(shifts.shift_hours) as shift_hours,
    sum(shifts.shift_pay) as shift_pay,
    sum(coalesce(covered.used_pay, 0)) as delivery_time_pay,
    sum(shifts.shift_pay) - sum(coalesce(covered.used_pay, 0)) as idle_pay,
    round(100.0 * sum(coalesce(covered.used_pay, 0)) / nullif(sum(shifts.shift_pay), 0), 1)
        as utilisation_pct,
    sum(coalesce(covered.orders, 0)) as orders_in_shifts,
    sum(case when covered.shift_id is null then 1 else 0 end) as shifts_without_orders,
    sum(coalesce(covered.bonuses, 0)) as bonus_pay
from shifts
left join covered on covered.shift_id = shifts.shift_id
group by shifts.city, shifts.vehicle_type
