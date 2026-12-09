-- CONTRACT MART. One row per day of week x daypart x spending category with at least
-- one posted purchase or refund (sparse: a missing row is zero). purchase_daypart is
-- 'unknown' for purchases Plaid sent no time for; check how much spend that is before
-- reading anything into the other dayparts.
select
    purchase_day_of_week as day_of_week,
    is_weekend,
    purchase_daypart as daypart,
    category,
    category_group,
    cast(count(*) filter (where amount > 0) as integer) as purchase_count,
    cast(coalesce(sum(amount) filter (where amount > 0), 0) as decimal(12, 2)) as gross_spend,
    cast(sum(amount) as decimal(12, 2)) as net_spend
from {{ ref('int_transactions_enriched') }}
where not is_pending and is_spend
group by all
