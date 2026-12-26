-- Every distinct landed order must reach staging, the fact table and the daily
-- mart once, and the daily mart must carry every delivered euro.
with landed as (
    select count(distinct order_id) as landed_orders
    from {{ source('landing', 'orders') }}
),

staged as (
    select count(*) as staged_orders
    from {{ ref('stg_orders') }}
),

facts as (
    select
        count(*) as fact_orders,
        sum(case when is_delivered then total_amount else 0 end) as fact_delivered_total
    from {{ ref('fct_orders') }}
),

daily as (
    select
        sum(orders) as daily_orders,
        sum(delivered_total) as daily_delivered_total
    from {{ ref('mart_daily_orders') }}
)

select *
from landed
cross join staged
cross join facts
cross join daily
where staged_orders <> landed_orders
    or fact_orders <> landed_orders
    or daily_orders <> landed_orders
    or daily_delivered_total <> fact_delivered_total
