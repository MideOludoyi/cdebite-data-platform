-- Every shift ends after it starts, every contract ends on or after it starts,
-- and every promotion ends on or after it starts.
select shift_id as record_id from {{ ref('stg_courier_shifts') }}
where shift_end_local <= shift_start_local
union all
select contract_id from {{ ref('stg_commission_contracts') }}
where effective_to < effective_from
union all
select campaign_promo_id from {{ ref('stg_promotions') }}
where end_date < start_date
