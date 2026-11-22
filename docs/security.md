# Security architecture

This project handles personal financial data and a Plaid access token. It follows the
same model as whoop-pipeline (see its `docs/security.md`); this page covers what differs.
`CLAUDE.md` holds the short version of the rules for AI coding sessions.

## What is protected

| Asset | Sensitivity | Examples |
|---|---|---|
| Transactions | **High**: shows where you are, what you buy, your routines | saved sync pages, `*.duckdb`, any amount, date, merchant or description |
| Your category rules and labels | **High**: a list of the places you shop | `data/labels/` |
| Trained classifier (phase 3) | **High**: its vocabulary holds your merchant names | `data/models/*.joblib` |
| Plaid access token | **High**: read access to the card's data until revoked | `access-production-...` |
| Plaid client ID and secret | **High**: lets someone act as this app | `PLAID_CLIENT_ID`, `PLAID_SECRET` |
| Synthetic sample data, taxonomy seeds | Public | `sample_data/`, `transform/seeds/` |
| Code, dbt models, tests | Public | everything else in git |

## Where each asset lives

| Asset | Mac (development) | Raspberry Pi (phase 4) | Git |
|---|---|---|---|
| Transactions, labels, models | `data/` (git-ignored) | `/opt/amex-pipeline/data/`, owner `amex`, 0700 | **never** |
| Access token | macOS Keychain | `/var/lib/amex-pipeline/`, owner `amex`, 0600 | **never** |
| Client ID and secret | `.env` (git-ignored) | `/etc/amex-pipeline/secrets.env`, root, 0600 | **never** |

**One owner for the Plaid Item.** Plaid access tokens don't rotate, so two machines
could share one. They still shouldn't: one fetching machine means one token to protect
and one place to revoke. Once the Pi fetches, the Mac's copy is deleted.

## Controls (as in whoop-pipeline)

- `.gitignore` ignores `data/`, `*.duckdb`, `*.parquet`, `*.joblib`, `.env*`, and every
  CSV and JSON outside `sample_data/` and the dbt seeds. gitleaks runs in pre-commit and CI.
- `sample_data/` comes from a seeded generator, and a test checks the committed files
  match its output byte for byte.
- Logs, errors and Dagster metadata contain names and counts only, never values (policy
  in `errors.py`). dbt runs quietly through `dbt_runner`. `tests/test_leaks.py` plants
  marker values and fails if they appear in any output or log.
- Claude Code deny rules (`.claude/settings.json`) block reading `data/`, DuckDB files,
  models, `.env`, the Plaid CLI's config, and running `plaid` itself.

## The analysis agent (phase 5)

A local open-source model will query this data. It's treated as untrusted code reading
sensitive data:
- **Contract marts only, read-only.** It gets a read-only connection (or a Parquet
  snapshot) of `fct_daily_spend_by_category` and `fct_daily_spend_by_merchant`. It never
  gets `fct_transactions`, raw tables, tokens or secrets.
- **No free text from outside parties.** Contract marts carry only your category names
  and the canonical merchant names from your rules, never Plaid's raw description. That
  keeps prompt-injection text such as `IGNORE PREVIOUS INSTRUCTIONS` out of the model's
  input.
- **No network egress.** The model server listens on `127.0.0.1` only, and the agent has
  no tools that send data anywhere (no web fetch, email or shell).
- **No writes.** The agent can't change data, rules or code.

## What is safe to share

The same as whoop-pipeline: CLI output (`load`, `dbt`, `report`), Dagster run statuses
and asset metadata, `systemctl status` and `systemd-analyze` output. Not safe: `--debug`
logs, `dbt --verbose`, Dagster's raw compute logs, anything under `data/`, `plaid` CLI
JSON output.

## If something leaks

| What leaked | Do this |
|---|---|
| Access token | Remove the Item (`/item/remove`, or `plaid item remove`), then link again. On the Trial plan this uses another Item slot |
| Client secret | Rotate it in the Plaid Dashboard (Team settings → Keys) and update `.env` / `secrets.env` |
| Transactions or labels committed | Rewrite history (`git filter-repo`), force-push, and treat what was pushed as public |
