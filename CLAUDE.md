# CLAUDE.md

Guidance for Claude Code in this repository.

## Project

Personal credit card transactions pipeline: Plaid `/transactions/sync` → saved JSON pages →
DuckDB `raw` → dbt (staging, intermediate, marts) → contract marts for a local analysis
agent. Modeled on `~/projects/whoop-pipeline`; keep the two consistent. Python 3.13 with uv
(`uv add`, `uv run`; never `pip install`). src layout: `src/amex_pipeline/`.

## Status

Read `docs/status.md` first: what's done, what's deployed on the Pi, and what's next.
Update it when a phase finishes or the deployment changes.

## Commands

- Tests: `uv run pytest` · lint: `uv run ruff check . && uv run ruff format --check .`
- Sample end to end: `uv run amex-pipeline build-sample-db && uv run amex-pipeline dbt --tmp-sample build`
- Regenerate synthetic data: `uv run amex-pipeline generate-sample` (then commit `sample_data/`)

## Design rules

- **No cross-source joins in dbt.** This project models its own data only. Joins to
  whoop-pipeline (or anything else) are documented in `docs/relationships.md` and in the
  contract marts' `meta`, and are done at query time.
- **Contract marts** (`access_tier: contract`) have enforced dbt contracts. Changing their
  columns is a breaking change: update `docs/relationships.md` too.
- **Categories:** your rules → (classifier, phase 3) → Plaid detailed (specific) → generic
  keyword hints (`transform/seeds/category_keyword_hints.csv`, whole words, no personal
  merchants) → Plaid detailed (catch-alls, `vague` in `pfc_category_map.csv`) → Plaid
  primary → `uncategorized`. The taxonomy is `transform/seeds/spend_categories.csv`;
  `pfc_category_map.csv` maps every Plaid detailed code.
- **Reviewing categories:** `category-stats` logs counts and Plaid codes only (safe to
  paste). `review-merchants` prints merchant names with `print()` for the user only; it
  must never log them.
- **Metrics:** weekly/monthly/summary/time-of-day marts roll up from the daily contract
  mart. `amex-pipeline metrics-report` writes a local HTML report (real amounts, 0600,
  under `data/reports/`; only its path is logged).

## Joining the platform

This repo is a domain of the personal data platform. System decisions live in
`~/projects/insights/docs/adr/`; use the `data-platform` skill when changing marts,
contracts or anything published.

- Every contract-mart column carries `meta: {sensitivity: internal|restricted}`
  (`tests/test_export.py` fails an untagged one). Free text, merchant names and IDs are
  `restricted`.
- `platform_export` writes the grain mart as Parquet to `AMEX_EXPORT_DIR`
  (`/var/lib/platform-export/amex` on the Pi): internal columns only, atomic, 0640.
  A contract change also updates `insights/contracts/amex/` and its staging view.
- Metrics are defined once in insights' semantic layer (ADR 014), not here. The
  pipeline-monitor summary stays until the dashboard reads the metrics API.

## Security (full version: docs/security.md)

- Develop and test against synthetic data only. Never read `.env*`, `data/`, `*.duckdb`,
  `*.joblib`, the Plaid CLI's config, or `~/projects/amex-export/exports/`. Don't work
  around a blocked read. Don't run the `plaid` CLI.
- The user runs every real-data command. Give the exact command and say which output is
  safe to paste (names, counts, statuses).
- Real category rules and labels describe the user's spending: they live in `data/labels/`,
  never in git. `sample_data/category_rules.csv` is synthetic.
- Errors and logs: names and counts only, never amounts, dates, merchants, descriptions,
  IDs or tokens. Raise `PipelineError` subclasses (`errors.py`); `cli.run()` handles the rest.
- The analysis agent reads contract marts only, read-only, with no network egress. Raw
  descriptions and merchant names never go into contract marts.
- Raspberry Pi: follow `~/.claude/CLAUDE.md` and the `pi-security` skill. Own system user
  `amex`, sandboxed units, nothing bound beyond 127.0.0.1, no work near 09:00
  America/New_York. Never touch whoop-pipeline's files, user or services.
- Changes to logging, errors, Dagster assets or deployment need `tests/test_leaks.py`
  passing plus gitleaks (`uv run pre-commit run --all-files`) before commit.
- **No personal details in git, ever** (the repo is public on GitHub): no names, user
  names, hostnames, IPs, emails, real merchant names, amounts or other real-data details, in
  files or commit messages. Real data stays on the Pi; real rules stay in
  `~/projects/amex-labels`. The `check-pii` pre-commit hook enforces this using private
  lists outside the repo (`~/.config/amex-pipeline/`); never bypass it with `--no-verify`,
  and never move those lists into the repo.
