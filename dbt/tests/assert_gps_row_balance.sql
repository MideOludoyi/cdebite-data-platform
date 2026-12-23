-- Each source row must contribute to exactly one of the three totals.
with raw_input as (
    select count(*) as raw_rows
    from {{ source('landing', 'driver_gps_pings') }}
),

accepted as (
    select
        count(*) as accepted_pings,
        coalesce(sum(repeat_count), 0) as extra_receipts
    from {{ ref('int_gps_pings') }}
),

rejected as (
    select coalesce(sum(source_row_count), 0) as rejected_rows
    from {{ ref('stg_gps_readings') }}
    where rejection_reason is not null
)

select raw_rows, accepted_pings, extra_receipts, rejected_rows
from raw_input
cross join accepted
cross join rejected
where raw_rows <> accepted_pings + extra_receipts + rejected_rows
