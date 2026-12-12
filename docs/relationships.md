# Joining amex-pipeline to other sources

This repository never joins its data to another source in dbt. Each source publishes
**contract marts** with a documented grain and keys; whoever does the analysis (you, or a
local agent) joins them at query time using the rules below. The same facts are in
machine-readable form in each mart's `meta` block (`transform/models/marts/_marts__models.yml`),
which dbt writes to `manifest.json`.

## Contract marts in this repo

| Mart | Grain | Notes |
|---|---|---|
| `marts.fct_daily_spend_by_category` | `spend_date` × `category` | Dense: every day and spending category, zeros included |
| `marts.fct_daily_spend_by_merchant` | `spend_date` × `canonical_merchant` | Sparse: a missing row means zero. Only merchants named by your rules |
| `marts.fct_weekly_spend_by_category` | `week_start` (Monday) × `category` | Dense. `is_complete` marks weeks fully inside the data range |
| `marts.fct_monthly_spend_by_category` | `month_start` × `category` | Dense. `is_complete` marks months fully inside the data range |
| `marts.fct_category_spend_summary` | `category` | Totals, share, average purchase, and weekly/monthly averages over complete periods |
| `marts.fct_spend_by_time_of_day` | `day_of_week` × `daypart` × `category` | Sparse. `daypart` is `unknown` when the issuer sent no time |

The weekly, monthly and summary marts are aggregates of `fct_daily_spend_by_category`, so
their totals always match it. For averages, use complete periods only: the first and last
week or month of the data are usually partial.

Every contract-mart column is tagged `meta.sensitivity`: `internal` (real values allowed
on the owner's own screens) or `restricted` (never served: `canonical_merchant`). Only
`fct_daily_spend_by_category` is exported to the data platform, as Parquet with its
internal columns (`orchestration/export.py`, insights ADR 003 and 008). The platform's
semantic layer computes weekly and monthly figures from it.

`marts.fct_transactions` is **private**. It isn't a contract mart and the agent must not
read it: its `description` and `merchant_name` are free text written by third parties.

## What `spend_date` means

- It's the day the purchase was **made** (Plaid's `authorized_date`), falling back to the
  posting date when Plaid doesn't send it. Purchases post 0–3 days later.
- It's a calendar date with **no time of day**. Time of day exists only in
  `fct_spend_by_time_of_day`, from Plaid's `authorized_datetime` converted to
  America/New_York (dbt var `local_timezone`). A timestamp of exactly midnight UTC is a
  placeholder (Amex sends these) and counts as no time. Card issuers often leave it out, so check
  the share of `daypart = 'unknown'` before reading anything into the dayparts. Dayparts:
  morning 05–11, afternoon 12–16, evening 17–21, late night 22–04 (local hour).
- A purchase at 1 am has that calendar date and `daypart = 'late_night'`.
- Only **posted** transactions count. Pending amounts can still change, so the last day or
  two before each sync will fill in later.
- Card payments, transfers and fees are not spending and are left out. Refunds net against
  the purchase's category, so `net_spend` can be negative.

## Joining to whoop-pipeline

whoop-pipeline's `marts.fct_cycles.cycle_date` is the local date you **woke up** to start
that cycle. A cycle runs from that wake-up to the next one.

| Question | Join | Why |
|---|---|---|
| Does a bad night change what I buy that day? | `spend_date = cycle_date` | Recovery and last night's sleep are scored on waking; that day's purchases come after |
| Does what I buy change the next night's sleep? | `spend_date = cycle_date - 1` | Spending on day D, then the sleep you wake from on D+1 |
| Do workouts change spending? | `spend_date = cycle_date` (strain, workout count) | Strain accumulates over the same waking day |

Pitfalls:
- **Late-night purchases.** A purchase after midnight but before you sleep has the next
  calendar date, but belongs to the previous cycle. The daily marts can't fix this; the
  late-night daypart shows how much spending it affects, when the issuer sends times.
  Treat same-day results as approximate, and check that a result holds at lags 0 and 1.
- **Weekly rhythms.** Groceries cluster on weekends and so may sleep changes. Compare
  against day-of-week before reading anything as cause and effect.
- **Low counts.** Most categories have zero purchases on most days. Prefer purchase counts
  and rolling windows (for example 7 days) over single-day dollar amounts, and report how
  many days support a pattern.
- **Coverage.** Only use days inside both sources' date ranges. A day with no WHOOP cycle
  is missing data, not a zero.
- **Step count** isn't in either source yet.
