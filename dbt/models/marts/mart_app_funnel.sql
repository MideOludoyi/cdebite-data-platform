-- Sessions reaching each funnel step by Lisbon date and platform. An order whose
-- session lacks an earlier step points to missing events, not a shortcut.
select
    cast(convert_timezone('UTC', 'Europe/Lisbon', session_started_at) as date) as session_date,
    device_platform,
    count(*) as sessions,
    sum(case when opened_app then 1 else 0 end) as opened_app,
    sum(case when viewed_restaurant then 1 else 0 end) as viewed_restaurant,
    sum(case when added_item then 1 else 0 end) as added_item,
    sum(case when started_checkout then 1 else 0 end) as started_checkout,
    sum(case when placed_order then 1 else 0 end) as placed_order,
    round(100.0 * sum(case when placed_order then 1 else 0 end) / count(*), 1) as conversion_pct,
    sum(
        case
            when placed_order
                and not (opened_app and viewed_restaurant and added_item and started_checkout)
                then 1
            else 0
        end
    ) as orders_missing_earlier_steps,
    avg(datediff(second, session_started_at, ordered_at) / 60.0) as avg_minutes_to_order
from {{ ref('int_session_funnel') }}
group by 1, 2
