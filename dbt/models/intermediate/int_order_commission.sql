-- The contract in force for each order on its Lisbon business date, with end
-- dates inclusive. Several matches are counted so the mart can flag them.
with orders as (
    select
        order_id,
        restaurant_id,
        cast(convert_timezone('UTC', 'Europe/Lisbon', placed_at) as date) as order_date
    from {{ ref('stg_orders') }}
),

matches as (
    select
        orders.order_id,
        contracts.contract_id,
        contracts.commission_pct,
        count(*) over (partition by orders.order_id) as matching_contracts,
        row_number() over (
            partition by orders.order_id
            order by contracts.effective_from desc, contracts.contract_id
        ) as match_rank
    from orders
    inner join {{ ref('stg_commission_contracts') }} as contracts
        on contracts.restaurant_id = orders.restaurant_id
        and orders.order_date between contracts.effective_from and contracts.effective_to
)

select order_id, contract_id, commission_pct, matching_contracts
from matches
where match_rank = 1
