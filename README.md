# amex-pipeline

Personal credit card transactions pipeline: Plaid → DuckDB → dbt, built like
whoop-pipeline. It publishes documented daily contract marts that a local analysis agent
can compare with WHOOP data, without any cross-source joins baked into dbt
(see `docs/relationships.md`). Security model: `docs/security.md`.

## Try it on synthetic data

```sh
uv sync
uv run amex-pipeline build-sample-db
uv run amex-pipeline dbt --tmp-sample build
uv run pytest
```

## Real data (Plaid)

```sh
uv run amex-pipeline auth set-token        # paste the access token when asked (not echoed)
uv run --env-file .env amex-pipeline auth check
uv run --env-file .env amex-pipeline fetch
uv run amex-pipeline load --source real && uv run amex-pipeline dbt --source real build
AMEX_SOURCE=real uv run --env-file .env amex-pipeline ui   # Dagster on 127.0.0.1:3000
```

## Models

| Layer | Model | |
|---|---|---|
| staging | `stg_plaid__transaction_events` | Typed sync events in Plaid's order |
| staging | `stg_plaid__transactions` | Current state after replaying added / modified / removed |
| staging | `stg_labels__category_rules` | Your merchant → category rules |
| intermediate | `int_transactions_categorized` | Rules → Plaid detailed → Plaid primary → uncategorized; pending dropped once posted |
| marts | `fct_transactions` | Private detail |
| marts | `fct_daily_spend_by_category` | **Contract**: day × category, dense |
| marts | `fct_daily_spend_by_merchant` | **Contract**: day × canonical merchant |

## Roadmap

Current state and next steps: `docs/status.md`.


1. ✅ Guardrails, synthetic data, loader, dbt models, unit and leak tests
2. ✅ Plaid fetch (`/transactions/sync` with a saved cursor; token in Keychain or a 0600 file) and Dagster assets (daily at 13:00 America/New_York, off by default)
3. Per-transaction classifier (scikit-learn, local) between rules and Plaid's category
4. ✅ Raspberry Pi deployment (`deploy/raspberry-pi/`: own `amex` user, sandboxed systemd, 1 GB cap, 13:00)
5. Read-only snapshots and the local analysis agent

Phase 3 (classifier) is next; see `docs/status.md`.
