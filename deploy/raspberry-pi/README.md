# Running amex-pipeline on a Raspberry Pi

The Pi syncs your card's transactions from Plaid once a day, so the schedule doesn't depend
on your Mac being awake, and it is the only machine that holds the Plaid access token.
It shares the Pi with whoop-pipeline and never touches that project's user, files or services.

Needs the same Pi as whoop-pipeline: 64-bit OS (`uname -m` prints `aarch64`), already
hardened (key-only SSH, no root login, `ufw` allowing only the home network,
unattended-upgrades). This guide opens no ports and adds no firewall rules.

## How it is set up

| What | Where | Who can read it |
|---|---|---|
| Code | `/opt/amex-pipeline` (a clone of a git bundle) | everyone; only root can change it |
| Data: sync pages, DuckDB, cursor, your rules, Dagster history | `/opt/amex-pipeline/data/` | the `amex` user only (0700) |
| Plaid access token | `/var/lib/amex-pipeline/access_token` | the `amex` user only (0600) |
| Plaid client ID and secret | `/etc/amex-pipeline/secrets.env` | root only (0600); systemd hands them to the service |
| Non-secret settings | `/etc/amex-pipeline/settings.env` (from `settings.env` here) | everyone |
| Status for pipeline-monitor: run times, results, counts | `/var/lib/pipeline-status/amex/status.json` | `amex` and the `pipeline-status` group (0640) |
| Chart totals for pipeline-monitor: spend per day/week and category, per month | `/var/lib/pipeline-summary/amex/summary.json` | `amex` and the `pipeline-summary` group (0640) |

- **`amex`** is a system user with no password and no login shell.
- **`amex-dagster-daemon`** starts at boot and runs the daily schedule (13:00
  America/New_York, away from whoop's 09:00 run).
- **`amex-dagster-web`** (the UI, `127.0.0.1:3001`) is installed but **not** started at
  boot, to save memory. Start it when you want it, and reach it through an SSH tunnel.
- Both run sandboxed (read-only system and code, no home folders, no capabilities), with a
  1 GB memory cap and lower CPU priority so they can't crowd out whoop-pipeline.
- **`amex-run`** runs one command as `amex` with the same settings and sandbox:
  `sudo amex-run <command>`.

Commands are marked **Mac** or **Pi**. Output marked *safe to paste* holds only names,
counts and statuses.

## 0. Check the Pi has room (Pi)

```sh
uname -m
free -h
df -h /opt
systemctl is-active whoop-dagster-daemon whoop-dagster-web
sudo ufw status
```
*Safe to paste.* You want `aarch64`, roughly 1.5 GB or more "available" memory, and some
free disk space.

## 1. Copy the code over (Mac, then Pi)

The Pi doesn't pull from GitHub (that would need a GitHub credential on the Pi), so the
code travels as a git bundle made from a commit that's already pushed. A bundle holds
committed files only, never `data/`, `.env` or anything git-ignored.
```sh
git -C ~/projects/amex-pipeline bundle create ~/amex-pipeline.bundle HEAD main   # Mac
scp ~/amex-pipeline.bundle <user>@<pi>.local:                                # Mac
rm ~/amex-pipeline.bundle                                                     # Mac
```
```sh
sudo git clone ~/amex-pipeline.bundle /opt/amex-pipeline                     # Pi
less /opt/amex-pipeline/deploy/raspberry-pi/setup.sh                          # Pi: read it first
sudo /opt/amex-pipeline/deploy/raspberry-pi/setup.sh                          # Pi
rm ~/amex-pipeline.bundle                                                     # Pi
```
`setup.sh` runs as root. It installs uv if needed, creates the `amex` user and the folders
above, installs the Python packages, and starts the daemon. Running it again is safe.
*Safe to paste:* its output.

## 2. Add the Plaid credentials (Pi)

Type them straight into the root-only file, so they never cross the network or land in a
file on your Mac:
```sh
sudo -e /etc/amex-pipeline/secrets.env
```
Add two lines, using the **Production** values from the Plaid Dashboard (Developers →
Keys):
```
PLAID_CLIENT_ID=...
PLAID_SECRET=...
```
Plain `NAME=value` lines, no `export`, no quotes. Then:
```sh
sudo systemctl restart amex-dagster-daemon
```
Never `cat` this file or paste it anywhere.

## 3. Move the access token to the Pi (Mac, then Pi)

Your card is already linked (one Plaid Item), and its access token lives in the Plaid
CLI's config on your Mac. Reusing it costs no Trial slot.

1. **Mac:** find the token (it starts with `access-production-`) in your own terminal,
   e.g. in the Plaid CLI's config file. Don't paste it into a chat or a file.
2. **Pi:** save it. The prompt doesn't echo, so it never appears on screen or in history:
   ```sh
   sudo amex-run auth set-token
   sudo amex-run auth status
   sudo amex-run auth check
   ```
   *Safe to paste:* `status` and `check` output (token location, institution ID, products,
   Item error code).
3. **Mac:** remove the Mac's copy, so only the Pi holds the token:
   ```sh
   plaid logout
   ```
   **Don't run `plaid item remove`:** that deletes the Item at Plaid and kills the
   token on the Pi too.

## 4. First sync (Pi)

```sh
sudo amex-run fetch              # first run: everything Plaid has for the card
sudo amex-run load               # sync pages + your rules -> data/amex.duckdb
sudo amex-run dbt build          # Done. PASS=... WARN=... ERROR=...
```
*Safe to paste:* all three (page and record counts, table row counts, test names and
statuses). A `WARN` on `uncategorized_share` just means more than 10% of spending needs
rules (next step).

## 5. Edit your category rules (Pi)

setup.sh started you with the generic sample rules. Edit them for your merchants:
```sh
sudo -e /opt/amex-pipeline/data/labels/category_rules.csv
sudo amex-run load && sudo amex-run dbt build
```
Columns: `priority, match_field (merchant_name or description), pattern, category,
canonical_merchant`. Categories are listed in `transform/seeds/spend_categories.csv`.
This file describes where you shop: keep it on the Pi and don't paste it.

## 6. Switch the schedule on (Pi, then Mac)

```sh
sudo systemctl start amex-dagster-web                    # Pi
ssh -N -L 3001:127.0.0.1:3001 <user>@<pi>.local          # Mac; leave it open
```
Go to http://localhost:3001, then **Automation** → `amex_daily_schedule` → on. Then close
the tunnel and `sudo systemctl stop amex-dagster-web` on the Pi. The daemon keeps running
the schedule without the UI.

## 7. Check the deployment (Pi)

```sh
sudo systemd-analyze verify /etc/systemd/system/amex-dagster-daemon.service
systemd-analyze security amex-dagster-daemon --no-pager | tail -1
systemctl status amex-dagster-daemon --no-pager --lines=0
sudo ufw status
```
*Safe to paste:* all four. Expect a low exposure score, the daemon `active (running)`, and
`ufw` rules unchanged.

## Day to day

| Task | Command (Pi) |
|---|---|
| Is it running? | `systemctl status amex-dagster-daemon --no-pager --lines=0` |
| Sync now | `sudo amex-run fetch && sudo amex-run load && sudo amex-run dbt build` |
| Update the code | Mac: make a bundle and `scp` it (step 1), then `sudo /opt/amex-pipeline/deploy/raspberry-pi/update.sh ~/amex-pipeline.bundle` and `rm ~/amex-pipeline.bundle` |
| Amex asks you to sign in again (`ITEM_LOGIN_REQUIRED`) | Reconnect with Plaid Link in update mode; this keeps the Item and its token |
| Service logs (local only, read before sharing) | `journalctl -u amex-dagster-daemon -n 50` |

**Not safe to share:** `journalctl` output until you've read it, Dagster's raw
stdout/stderr, `--debug` logs, and anything in `/opt/amex-pipeline/data/`,
`/var/lib/amex-pipeline/` or `/etc/amex-pipeline/secrets.env`.

## pipeline-monitor

After every daily run, three Dagster sensors write `/var/lib/pipeline-status/amex/status.json`
for pipeline-monitor (`~/projects/pipeline-monitor`, the Mac dashboard). It holds run times, results,
the failed step, an error kind, rows synced, dbt PASS/WARN/ERROR counts with failing test
names, and whether Plaid auth works: no amounts, merchants, dates of transactions, IDs or
messages. See `src/amex_pipeline/orchestration/status.py`.

The folder is created by pipeline-monitor's `setup.sh`, so **run that first**, then update
amex-pipeline (`update.sh` restarts the daemon). The service's sandbox only makes the folder
writable if it exists when the service starts; until then nothing is written and nothing
breaks.

Check (Pi): `sudo ls -l /var/lib/pipeline-status/amex/` after the next run, then `sudo -u monitor pipelines`.
*Safe to paste:* both.

### Chart totals

The daily job's last step, `pipeline_monitor_summary`, writes
`/var/lib/pipeline-summary/amex/summary.json` for pipeline-monitor's charts: net spend per
day and category (last 90 days), per week and category (last 52 weeks), and per month (last
24). **Totals only**: no transactions, merchants, descriptions or IDs. The data stays on
the Pi; the Mac app fetches it over a locked key and keeps it in memory only. A problem
writing it is logged and never fails the run. See `src/amex_pipeline/orchestration/summary.py`.

Same order as above: pipeline-monitor's `setup.sh` (which creates the folder) first, then
`update.sh` here.

Check (Pi), after the next run: `sudo -u monitor-data pipeline-summaries`.
*Safe to paste:* that table (series names, point counts, date ranges). **Never paste
`summary.json` or `pipeline-summaries --json`:** they hold your real totals.

## If the token or SD card is lost

- **SD card lost or stolen:** the token is readable from the card (no encryption at rest).
  Remove the Item in the Plaid Dashboard (or `/item/remove`), then link the card again
  (one Trial slot).
- **SD card dead:** set up a new card and repeat steps 0–4. Deleting `data/state/` makes the
  next fetch re-download everything Plaid still holds.
