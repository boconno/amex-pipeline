# amex-pipeline

A personal data pipeline for my credit card spending. It pulls American Express
transactions through [Plaid](https://plaid.com) (a bank-data API), stores them in
[DuckDB](https://duckdb.org), and uses [dbt](https://www.getdbt.com) to categorize them
and build daily, weekly and monthly spending tables. It runs every day on a Raspberry Pi,
scheduled by [Dagster](https://dagster.io).

> **All data in this repository is synthetic.** Real transactions, tokens and merchant
> names never leave the machine running the pipeline.

**Why:** to see where the money goes (by category, time of day and day of week) and,
later, to compare spending with sleep and recovery from my
[whoop-pipeline](https://github.com/boconno/whoop-pipeline). The final tables are
*contracts*: fixed, documented shapes (one row per day per category, for example) that a
local analysis agent can rely on. The two sources are deliberately not joined inside dbt;
[`docs/relationships.md`](docs/relationships.md) describes how they line up instead.

**Built with:** Python, uv, Plaid, DuckDB, dbt, Dagster, systemd. Security model:
[`docs/security.md`](docs/security.md).

## Try it on synthetic data

No Plaid account needed:

```sh
uv sync
uv run amex-pipeline build-sample-db
uv run amex-pipeline dbt --tmp-sample build
uv run pytest
```

## Real data (Plaid)

Needs Plaid API credentials in a git-ignored `.env` and an access token for your card.

```sh
uv run amex-pipeline auth set-token        # paste the access token when asked (not echoed)
uv run --env-file .env amex-pipeline auth check
uv run --env-file .env amex-pipeline fetch
uv run amex-pipeline load --source real && uv run amex-pipeline dbt --source real build
AMEX_SOURCE=real uv run --env-file .env amex-pipeline ui   # Dagster on 127.0.0.1:3000
uv run amex-pipeline metrics-report --source real          # data/reports/spend-metrics.html
uv run amex-pipeline category-stats --source real          # counts only: safe to share
uv run amex-pipeline review-merchants --source real        # merchant names: private
```

The metrics report is a single offline HTML file (no network requests, mode 0600): weekly
and monthly spend, average spend by category, time of day and day of week. It shows real
amounts, so don't share it. On sample data: `uv run amex-pipeline metrics-report --tmp-sample`.

## Models

Data moves through dbt in layers: *staging* cleans what Plaid sends, *intermediate* adds
categories and dates, and *marts* are the final tables.

| Layer | Model | |
|---|---|---|
| staging | `stg_plaid__transaction_events` | Typed sync events in Plaid's order |
| staging | `stg_plaid__transactions` | Current state after replaying added / modified / removed |
| staging | `stg_labels__category_rules` | Your merchant → category rules |
| intermediate | `int_transactions_categorized` | Rules → Plaid detailed → keyword hints → Plaid primary → uncategorized; pending dropped once posted |
| intermediate | `int_transactions_enriched` | Adds week, month, day of week, local hour and daypart |
| marts | `fct_transactions` | Private detail |
| marts | `fct_daily_spend_by_category` | **Contract**: day × category, dense |
| marts | `fct_daily_spend_by_merchant` | **Contract**: day × canonical merchant |
| marts | `fct_weekly_spend_by_category` | **Contract**: week × category, dense, `is_complete` |
| marts | `fct_monthly_spend_by_category` | **Contract**: month × category, dense, `is_complete` |
| marts | `fct_category_spend_summary` | **Contract**: per category totals and weekly / monthly averages |
| marts | `fct_spend_by_time_of_day` | **Contract**: day of week × daypart × category |

## Roadmap

1. ✅ Guardrails, synthetic data, loader, dbt models, unit and leak tests
2. ✅ Plaid fetch (`/transactions/sync` with a saved cursor; token in Keychain or a 0600 file) and Dagster assets (daily at 13:00 America/New_York, off by default)
3. Per-transaction classifier (scikit-learn, local) between rules and Plaid's category
4. ✅ Raspberry Pi deployment (`deploy/raspberry-pi/`: own `amex` user, sandboxed systemd, 1 GB cap, 13:00)
5. Read-only snapshots and the local analysis agent

Phase 3 (classifier) is next. Current state and next steps:
[`docs/status.md`](docs/status.md).
