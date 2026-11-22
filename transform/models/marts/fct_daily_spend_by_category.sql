-- CONTRACT MART (read by the analysis agent). One row per day x spending category,
-- with zeros on days with no purchases, so "no DoorDash that day" is a 0, not a gap.
-- Posted transactions only: pending amounts can still change. Card payments, transfers
-- and fees are left out (is_spend = false). Refunds net against the category.
with posted as (
    select * from {{ ref('int_transactions_categorized') }}
    where not is_pending and is_spend
),

bounds as (
    select min(purchase_date) as first_day, max(purchase_date) as last_day from posted
),

days as (
    select cast(d as date) as spend_date
    from bounds, range(first_day, last_day + interval 1 day, interval 1 day) as t(d)
),

categories as (
    select category, category_group from {{ ref('spend_categories') }} where is_spend
),

daily as (
    select
        purchase_date as spend_date,
        category,
        count(*) filter (where amount > 0) as purchase_count,
        sum(amount) filter (where amount > 0) as gross_spend,
        -sum(amount) filter (where amount < 0) as refunds
    from posted
    group by all
)

select
    days.spend_date,
    c.category,
    c.category_group,
    cast(coalesce(daily.purchase_count, 0) as integer) as purchase_count,
    cast(coalesce(daily.gross_spend, 0) as decimal(12, 2)) as gross_spend,
    cast(coalesce(daily.refunds, 0) as decimal(12, 2)) as refunds,
    cast(coalesce(daily.gross_spend, 0) - coalesce(daily.refunds, 0) as decimal(12, 2))
        as net_spend
from days
cross join categories as c
left join daily on daily.spend_date = days.spend_date and daily.category = c.category
