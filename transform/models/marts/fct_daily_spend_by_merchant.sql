-- CONTRACT MART (read by the analysis agent). One row per day x canonical merchant,
-- for days with at least one posted purchase or refund there. Only merchants named by
-- your rules appear (e.g. "DoorDash"), never Plaid's raw statement text, so free text
-- written by third parties never reaches the agent.
select
    purchase_date as spend_date,
    canonical_merchant,
    category,
    cast(count(*) filter (where amount > 0) as integer) as purchase_count,
    cast(sum(amount) as decimal(12, 2)) as net_spend
from {{ ref('int_transactions_categorized') }}
where not is_pending and is_spend and canonical_merchant is not null
group by all
