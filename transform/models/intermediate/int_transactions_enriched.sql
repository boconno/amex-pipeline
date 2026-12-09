-- Categorized transactions plus calendar and time-of-day fields for the metric marts.
--
-- Time of day comes only from Plaid's authorized_datetime (UTC), converted to
-- var('local_timezone'). Card issuers often leave it out; then purchase_hour is null and
-- purchase_daypart is 'unknown'. Plaid's `datetime` is when the purchase *posted*, so
-- it's never used for time of day.
--
-- Some issuers (Amex among them) send a placeholder of exactly 00:00:00 UTC instead of a
-- time, which would put every purchase at 7-8 pm New York time. A timestamp at exactly
-- midnight UTC is treated as no time: a real one lands there about once in 86,400.
--
-- Dayparts (local hour): morning 05-11, afternoon 12-16, evening 17-21, late_night 22-04.
with txns as (
    select * from {{ ref('int_transactions_categorized') }}
),

timed as (
    select
        *,
        case
            when cast(timezone('UTC', authorized_at) as time) <> time '00:00:00'
                then timezone('{{ var("local_timezone") }}', authorized_at)
        end as authorized_at_local
    from txns
)

select
    *,
    cast(date_trunc('week', purchase_date) as date) as purchase_week,  -- Monday
    cast(date_trunc('month', purchase_date) as date) as purchase_month,
    cast(isodow(purchase_date) as integer) as purchase_day_of_week,  -- 1 = Monday
    isodow(purchase_date) in (6, 7) as is_weekend,
    cast(hour(authorized_at_local) as integer) as purchase_hour,
    case
        when authorized_at_local is null then 'unknown'
        when hour(authorized_at_local) between 5 and 11 then 'morning'
        when hour(authorized_at_local) between 12 and 16 then 'afternoon'
        when hour(authorized_at_local) between 17 and 21 then 'evening'
        else 'late_night'
    end as purchase_daypart
from timed
