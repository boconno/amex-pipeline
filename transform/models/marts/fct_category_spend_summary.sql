-- CONTRACT MART. One row per spending category: totals over the whole data range, plus
-- weekly and monthly averages over complete periods only (zero weeks count as zero).
-- Summing avg_weekly_net_spend over all categories gives the overall weekly average.
with weekly as (
    select * from {{ ref('fct_weekly_spend_by_category') }}
),

monthly as (
    select * from {{ ref('fct_monthly_spend_by_category') }}
),

totals as (
    select
        category,
        any_value(category_group) as category_group,
        sum(purchase_count) as purchase_count,
        sum(gross_spend) as gross_spend,
        sum(refunds) as refunds,
        sum(net_spend) as net_spend
    from weekly
    group by category
),

week_avgs as (
    select
        category,
        count(*) as complete_weeks,
        avg(net_spend) as avg_weekly_net_spend,
        avg(purchase_count) as avg_weekly_purchases
    from weekly
    where is_complete
    group by category
),

month_avgs as (
    select category, count(*) as complete_months, avg(net_spend) as avg_monthly_net_spend
    from monthly
    where is_complete
    group by category
),

all_spend as (
    select sum(net_spend) as net_spend from totals
)

select
    t.category,
    t.category_group,
    cast(t.purchase_count as integer) as purchase_count,
    cast(t.gross_spend as decimal(12, 2)) as gross_spend,
    cast(t.refunds as decimal(12, 2)) as refunds,
    cast(t.net_spend as decimal(12, 2)) as net_spend,
    cast(t.net_spend / nullif(a.net_spend, 0) as double) as share_of_net_spend,
    cast(t.gross_spend / nullif(t.purchase_count, 0) as decimal(12, 2)) as avg_purchase,
    cast(coalesce(w.complete_weeks, 0) as integer) as complete_weeks,
    cast(w.avg_weekly_net_spend as decimal(12, 2)) as avg_weekly_net_spend,
    cast(w.avg_weekly_purchases as double) as avg_weekly_purchases,
    cast(coalesce(m.complete_months, 0) as integer) as complete_months,
    cast(m.avg_monthly_net_spend as decimal(12, 2)) as avg_monthly_net_spend
from totals as t
cross join all_spend as a
left join week_avgs as w on w.category = t.category
left join month_avgs as m on m.category = t.category
