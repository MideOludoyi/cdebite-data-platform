-- Courier pay per delivered order, costed by the courier time the order used:
-- pickup-to-delivery hours at the courier's average hourly rate from the shift
-- tracker (the city average if the courier has no shifts), plus the shift's
-- per-order bonus when the pickup falls inside a recorded shift. Paid shift
-- hours that no delivery used are idle pay in the shift utilisation mart.
with shifts as (
    select
        shift_id,
        courier_id,
        peak_bonus_per_order,
        convert_timezone('{{ var("shift_timezone") }}', 'UTC', shift_start_local) as shift_start_at,
        convert_timezone('{{ var("shift_timezone") }}', 'UTC', shift_end_local) as shift_end_at
    from {{ ref('stg_courier_shifts') }}
),

courier_rates as (
    select courier_id, avg(base_hourly_rate) as hourly_rate
    from {{ ref('stg_courier_shifts') }}
    group by courier_id
),

city_rates as (
    select city, avg(base_hourly_rate) as hourly_rate
    from {{ ref('stg_courier_shifts') }}
    group by city
),

deliveries as (
    select
        orders.order_id,
        orders.courier_id,
        orders.picked_up_at,
        datediff(second, orders.picked_up_at, orders.delivered_at) / 3600.0 as courier_hours,
        couriers.city
    from {{ ref('stg_orders') }} as orders
    left join {{ ref('stg_couriers') }} as couriers on couriers.courier_id = orders.courier_id
    where orders.order_status = 'delivered'
),

in_shift as (
    select
        deliveries.order_id,
        shifts.shift_id,
        shifts.peak_bonus_per_order,
        row_number() over (
            partition by deliveries.order_id order by shifts.shift_start_at desc, shifts.shift_id
        ) as match_rank
    from deliveries
    inner join shifts
        on shifts.courier_id = deliveries.courier_id
        and deliveries.picked_up_at >= shifts.shift_start_at
        and deliveries.picked_up_at < shifts.shift_end_at
),

costed as (
    select
        deliveries.order_id,
        in_shift.shift_id,
        deliveries.courier_hours,
        coalesce(courier_rates.hourly_rate, city_rates.hourly_rate) as hourly_rate,
        case when courier_rates.hourly_rate is null then 'city_average' else 'courier_average' end
            as rate_basis,
        coalesce(in_shift.peak_bonus_per_order, 0) as order_bonus
    from deliveries
    left join in_shift on in_shift.order_id = deliveries.order_id and in_shift.match_rank = 1
    left join courier_rates on courier_rates.courier_id = deliveries.courier_id
    left join city_rates on city_rates.city = deliveries.city
)

select
    *,
    courier_hours * hourly_rate as time_pay,
    courier_hours * hourly_rate + order_bonus as courier_cost
from costed
