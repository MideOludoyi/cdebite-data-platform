-- Payment failures and recoveries by method. An order counts as recovered when
-- a failed attempt is followed by a successful one.
with attempts as (
    select
        payment_method,
        count(*) as attempts,
        sum(case when is_successful then 0 else 1 end) as failed_attempts,
        sum(case when is_retry then 1 else 0 end) as retry_attempts,
        sum(case when is_retry and is_successful then 1 else 0 end) as successful_retries,
        sum(case when is_successful then amount else 0 end) as collected_amount
    from {{ ref('fct_payments') }}
    group by payment_method
)

select
    payment_method,
    attempts,
    failed_attempts,
    round(100.0 * failed_attempts / attempts, 1) as failed_pct,
    retry_attempts,
    successful_retries,
    round(100.0 * successful_retries / nullif(retry_attempts, 0), 1) as retry_success_pct,
    collected_amount
from attempts
