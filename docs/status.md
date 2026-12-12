# Project status

Last updated: 2026-12-12. Read this first when resuming work. Design background:
`docs/security.md` (threat model) and `docs/relationships.md` (how to join to other sources).

## Goal

Find patterns between WHOOP outcomes (sleep, recovery, strain, workouts) and kinds of card
spending (groceries, food delivery, clothing, ...). Each source has its own pipeline
and documented contract marts. A local open-source model will do the analysis, reading
those marts read-only. There are no cross-source joins in dbt.

## Done

| Phase | What | Commit |
|---|---|---|
| 1 | Guardrails (gitignore, gitleaks, CI, Claude deny rules), seeded synthetic Plaid data, loader, dbt staging → intermediate → marts, contract marts with enforced contracts, dbt unit tests, leak tests | `a33f02e` |
| 2 | Plaid client + cursor-based `/transactions/sync` (atomic page saves, mutation restarts), token in Keychain or 0600 file, `auth` commands, Dagster assets, quiet dbt, daily schedule | `a33f02e` |
| 4 | Raspberry Pi deployment: `amex` user, sandboxed units, 1 GB cap, UI on demand at 127.0.0.1:3001, `amex-run`, bundle-based updates, deploy tests | `69315d4` |

## Deployed state (Raspberry Pi)

- Running commit `d741a87` (subscriptions category, deployed 2026-12-08; before it
  `62ad918` and `924dc6c` the same day, `0eddb10` on 2026-12-04, `69315d4` on 2026-11-22).
  Later commits that change only docs don't need a redeploy.
- 2026-12-09: history was rewritten to change the commit author name, so every commit ID
  changed (the IDs above are the new ones; the Pi still shows the old ID `98a5446` for
  `d741a87`). The next Pi update can't fast-forward: use fetch + `reset --hard` instead of
  `update.sh` that once. Never delete `/opt/amex-pipeline` to re-clone: `data/` lives in it.
- After the metrics deploy: `dbt build` PASS=77 WARN=0 ERROR=0 on real data (so under 10%
  of spend is uncategorized), daemon restarted cleanly, `sudo amex-run metrics-report`
  wrote `/opt/amex-pipeline/data/reports/spend-metrics.html`.
- `amex-dagster-daemon` is enabled and running. The `amex_daily_schedule` is **on**:
  13:00 America/New_York (whoop-pipeline runs at 09:00).
- `amex-dagster-web` is installed but stopped. Start it when needed and reach it through
  an SSH tunnel to `127.0.0.1:3001`.
- First real sync: 1 page, 290 transactions (Plaid's default ~90 days), `dbt build`
  PASS=48 WARN=0 ERROR=0.
- Checks at deploy time: `systemd-analyze security` exposure **3.0 OK**, `verify` clean,
  `ufw` unchanged (SSH and mDNS from the home network only), whoop-pipeline services
  still active.
- **Plaid:** Trial plan, one Production Item (American Express, `ins_10`), products
  `transactions` and `liabilities`. The CLI showed 1 of 20 Item adds used, though Plaid's
  docs say 10. Linking again or removing an Item uses up a slot.
- **The access token exists only on the Pi**, at `/var/lib/amex-pipeline/access_token`.
  The Mac's Plaid CLI config was deleted. Older Time Machine backups may still hold that
  file (risk accepted).
- **Plaid client ID and secret:** only in `/etc/amex-pipeline/secrets.env` on the Pi.
- **Category rules:** 60 rules from `~/projects/amex-labels` (the old file is kept as `.bak`), at
  `/opt/amex-pipeline/data/labels/category_rules.csv` on the Pi.

## Data platform export (built 2026-12-12, not deployed)

Part of the platform in `~/projects/insights` (plan step 4; ADRs 003, 008).
- Sensitivity tags on every contract-mart column (`canonical_merchant` restricted).
- `platform_export` asset: `fct_daily_spend_by_category` as Parquet in
  `AMEX_EXPORT_DIR`, internal columns only, mode 0640, atomic. Skips while the folder is
  missing; once it exists, a failed export fails the run.
- Deploy files: `AMEX_EXPORT_DIR=/var/lib/platform-export/amex` in `settings.env`,
  optional `ReadWritePaths` in both units. The folder (`root` 0755 parent; `amex` folder
  owned `amex:platform-export`, 2750) is created by the platform's setup in insights plan
  step 6, and this commit deploys in that same Pi session.

## pipeline-monitor chart totals (built 2026-12-09, not deployed)

A last step in the daily job, `pipeline_monitor_summary` (`orchestration/summary.py`),
writes totals for pipeline-monitor's data charts to `AMEX_SUMMARY_DIR`
(`/var/lib/pipeline-summary/amex`): net spend per day and category (90 days), per week
and category (52 weeks), and per month (24). Totals only, categories as keys, never a
transaction or merchant; checked in tests against pipeline-monitor's own validator. Both
units got an optional `ReadWritePaths` for the folder. Deploy after pipeline-monitor's
`setup.sh` (step 8 of its plan), then `update.sh` here; note the one-time fetch +
`reset --hard` (see "Deployed state").

## pipeline-monitor status file (deployed 2026-12-04)

Run-status sensors write a values-free status file for the `~/projects/pipeline-monitor`
dashboard (`orchestration/status.py`, `AMEX_STATUS_DIR` in `settings.env`, an optional
`ReadWritePaths` in both units). Deployed with commit `0eddb10`: daemon running, no errors
after restart, `systemd-analyze security` still **3.0 OK**. The first file appears after
the next daily run. Deploy order for changes: pipeline-monitor's `setup.sh` first, then
this repo's `update.sh` (see the deploy README's "pipeline-monitor" section).
Watch: the sensors' effect on the daemon's idle CPU (the dashboard's amex page shows it).

## Spending metrics (commit `924dc6c`, deployed 2026-12-08)

- New `gas` category; more Plaid detailed codes mapped; generic keyword hints
  (`category_keyword_hints.csv`, whole-word match) between Plaid detailed and Plaid primary.
- `int_transactions_enriched`: week, month, day of week, local hour, daypart (`unknown`
  without `authorized_datetime`).
- Contract marts: weekly / monthly by category, category summary, time of day.
- `amex-pipeline metrics-report`: offline HTML report (0600, `data/reports/`).
- Synthetic data now carries times on ~75% of purchases plus gas and keyword-only merchants.
- Open question on real data: how many Amex purchases come with `authorized_datetime`.
  The report's "Time of day known" tile answers it (not yet reported back).
- View the report: on the Pi `sudo install -o <user> -m 600 .../data/reports/spend-metrics.html ~/`,
  `scp` it to the Mac, then delete the Pi copy. It holds real amounts: never commit or share it.

## Metrics v2 (commit `62ad918`, deployed 2026-12-08)

First real report: every purchase had a time, all in the evening, which means Amex sends
`authorized_datetime` as midnight UTC placeholders. Plaid's broad guess covered about a
quarter of purchases (detailed codes missing from the map), so "Other shopping" led, and
the only rules were the starter ones.
- Midnight-UTC timestamps are treated as no time; the report adapts when no times exist.
- `pfc_category_map.csv` covers every Plaid detailed code, with a `vague` flag for
  catch-alls (keywords go first). New categories: department_stores, electronics,
  convenience, home_goods, pets. Seeds always full-refresh.
- Report: top merchants fall back to Plaid's merchant name (tagged), median week tile.
- `category-stats` (paste-safe counts) and `review-merchants` (private, print only).

Results on real data after deploy (dbt PASS=77 WARN=0 ERROR=0, 295 posted purchases):
- **Time of day is not available for Amex via Plaid:** 295 of 295 `authorized_datetime`
  values are midnight-UTC placeholders. The report shows day-of-week views only. The
  time-of-day mart stays for any future source that sends real times.
- Sources: 282 plaid_detailed, 10 keyword, 3 rule, 0 plaid_primary (was 76).
- Remaining fuzzy placements: 15 GENERAL_MERCHANDISE_OTHER_GENERAL_MERCHANDISE ->
  general_shopping, 7 GENERAL_SERVICES_OTHER_GENERAL_SERVICES -> uncategorized. The fix
  is user rules: `sudo amex-run review-merchants`, then `sudo -e` the rules file, then
  `sudo amex-run load && sudo amex-run dbt build`.
- 2026-12-08: Claude classified the 132 unruled merchants (names only, shared by the user)
  and wrote rules that fix Plaid's mistakes, add a `subscriptions` category, and name
  frequent merchants. Plaid's categories were mostly right, so the rest stay with Plaid.
  The rules live in a private local repo, `~/projects/amex-labels` (no remote), and get
  copied to the Pi with `scp` + `sudo install`.
  Deployed with `d741a87`: 60 rules, dbt PASS=77. Sources: 203 rule, 87 plaid_detailed,
  5 keyword; 0 uncategorized; 7 purchases left in general_shopping catch-alls. Two guesses
  to verify are noted in `~/projects/amex-labels` (real merchant names stay out of this repo).

## Next

### Phase 3: categorization quality
1. **Rules review command:** a command run on the Pi (`sudo amex-run review`) that shows
   the **user** their top uncategorized or Plaid-only merchants with counts, so they can
   write rules with `sudo -e .../category_rules.csv`. It shows real merchant names, so it
   must say it's not for pasting, and it must never log.
2. **Classifier:** scikit-learn (TF-IDF on merchant name and description, plus Plaid
   category and amount band, then logistic regression), trained locally on rule-labeled
   rows. It runs as a Dagster Python asset that writes `transaction_predictions` (label,
   confidence, model version). In `int_transactions_categorized` it sits between the
   rules and the Plaid fallbacks, with a confidence threshold below which a row becomes
   `needs_review`. The model file goes in `data/models/` and is treated as sensitive.
3. **Idle CPU:** both Dagster daemons on the Pi idle at about 16–17% of one core
   (whoop's too). Likely cause, not confirmed: each code-server reload re-parses the dbt
   project. Fix: parse at deploy time and load the saved `manifest.json` in
   `orchestration/dbt.py`. Make the same change in whoop-pipeline in its own session.
4. **Small fix:** the missing-credentials hint says to use `.env`. On the Pi it should
   point to `/etc/amex-pipeline/secrets.env`.

### Phase 5: analysis agent
- It reads only the contract marts (`fct_daily_spend_by_category`,
  `fct_daily_spend_by_merchant`) and whoop's day-level marts, read-only (a read-only
  DuckDB connection or Parquet snapshots).
- No network egress (model server on 127.0.0.1), and no write, shell or web tools.
- Raw descriptions never reach it. Only canonical merchant names from your rules do.
- Where it runs is still open. The 4 GB Pi is probably too small for a useful model next
  to both pipelines, so the likely answer is the Mac, reading read-only snapshots pulled
  from the Pi.
- whoop-pipeline will need its own documented contract marts. Its `fct_cycles.cycle_date`
  is the wake-up date; see `docs/relationships.md`.

### Later / optional
- No CSV backfill (decided 2026-12-09): history starts at the first Plaid sync (about 90
  days before 2026-11-22) and grows on the Pi from there, since synced pages are never
  deleted.
- Step count isn't in either source (WHOOP's API doesn't expose it here). It would need
  another source, such as Apple Health.
- If the Trial ends or a paid plan is chosen, `liabilities` on the Item would also be
  billed. Only `transactions` is needed.

## Lessons from the first deployment

- Make the git bundle only after committing, and check with
  `git bundle list-heads <bundle>` on the Pi before cloning.
- Git refuses root-owned repos for normal users ("dubious ownership"). Use `sudo git -C
  /opt/amex-pipeline ...` rather than adding a `safe.directory` exception.
- Paste one command at a time before a hidden prompt (`auth set-token`). Later lines can
  be read as the prompt's input.
- `plaid logout` doesn't delete linked Items or tokens from the CLI config, and its
  warning suggests `plaid item remove`. **Never run that:** it would kill the Pi's token.
