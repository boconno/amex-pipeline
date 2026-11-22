"""Fetch new transaction changes with /transactions/sync and save each page as JSON.

How a run works:
1. Start from the cursor saved by the last successful run (none on the first run, which
   fetches the whole history Plaid has for the Item).
2. Request pages until has_more is false, writing each page to a temporary folder.
3. If Plaid reports TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION (data changed mid-run),
   discard this run's pages and start again from the same starting cursor, as Plaid's
   docs require.
4. Only when every page is saved: move them into the sync folder, then save the new
   cursor. A crash before that leaves the old cursor, so the next run fetches the same
   changes again; replaying them in dbt is harmless (the latest event wins).

Files are named <run time UTC>-<page>.json, so sorting by name gives Plaid's order.
"""

import datetime as dt
import json
import logging
import os
import shutil
from dataclasses import dataclass
from pathlib import Path

from amex_pipeline.errors import ExternalServiceError
from amex_pipeline.plaid_api.client import PlaidClient, PlaidError, _code

PAGE_SIZE = 500  # Plaid's maximum for /transactions/sync
MAX_PAGES = 200  # safety stop: 100,000 changes in one run
MAX_RESTARTS = 3
MUTATION_ERROR = "TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION"
CURSOR_FILE = "cursor.json"

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class SyncResult:
    pages: int
    added: int
    modified: int
    removed: int
    first_sync: bool
    restarts: int


def _state_file(state_dir: Path) -> Path:
    return state_dir / CURSOR_FILE


def load_cursor(state_dir: Path) -> str | None:
    path = _state_file(state_dir)
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text()).get("cursor") or None
    except (OSError, ValueError, AttributeError):
        raise ExternalServiceError(
            "the saved sync cursor is unreadable",
            hint=f"delete {CURSOR_FILE} to sync from scratch (safe: dbt de-duplicates)",
        ) from None


def _save_cursor(state_dir: Path, cursor: str) -> None:
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = _state_file(state_dir).with_suffix(".tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump({"cursor": cursor}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, _state_file(state_dir))


def _run_pages(client: PlaidClient, cursor: str | None, temp_dir: Path, run: str):
    """Fetch every page from `cursor` into temp_dir. Returns (next cursor, counts)."""
    counts = {"pages": 0, "added": 0, "modified": 0, "removed": 0}
    seen_cursors = set()
    while True:
        body = {"count": PAGE_SIZE}
        if cursor:
            body["cursor"] = cursor
        page = client.post("/transactions/sync", body)
        changes = {k: page.get(k) for k in ("added", "modified", "removed")}
        next_cursor = page.get("next_cursor")
        if not all(isinstance(v, list) for v in changes.values()) or not next_cursor:
            raise ExternalServiceError("unexpected /transactions/sync response format from Plaid")

        counts["pages"] += 1
        for kind, records in changes.items():
            counts[kind] += len(records)
        (temp_dir / f"{run}-{counts['pages']:03d}.json").write_text(json.dumps(page, indent=1))

        if not page.get("has_more"):
            return next_cursor, counts
        if next_cursor in seen_cursors or counts["pages"] >= MAX_PAGES:
            raise ExternalServiceError("Plaid kept returning more pages; stopped to be safe")
        seen_cursors.add(next_cursor)
        cursor = next_cursor


def sync_transactions(
    client: PlaidClient, sync_dir: Path, state_dir: Path, now: dt.datetime | None = None
) -> SyncResult:
    now = now or dt.datetime.now(dt.UTC)
    run = now.strftime("%Y-%m-%dT%H%M%SZ")
    start_cursor = load_cursor(state_dir)
    sync_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    for leftover in sync_dir.glob(".tmp-*"):
        shutil.rmtree(leftover, ignore_errors=True)  # from a run that crashed

    temp_dir = sync_dir / f".tmp-{run}"
    for restart in range(MAX_RESTARTS + 1):
        shutil.rmtree(temp_dir, ignore_errors=True)
        temp_dir.mkdir(mode=0o700)
        try:
            next_cursor, counts = _run_pages(client, start_cursor, temp_dir, run)
            break
        except PlaidError as err:
            if err.error_code != MUTATION_ERROR or restart == MAX_RESTARTS:
                shutil.rmtree(temp_dir, ignore_errors=True)
                raise
            log.info("Plaid's data changed during the sync; starting this run again")
        except BaseException:
            shutil.rmtree(temp_dir, ignore_errors=True)
            raise

    for page_file in sorted(temp_dir.glob("*.json")):
        os.replace(page_file, sync_dir / page_file.name)
    temp_dir.rmdir()
    _save_cursor(state_dir, next_cursor)

    result = SyncResult(first_sync=start_cursor is None, restarts=restart, **counts)
    log.info(
        "synced %d page(s): %d added, %d modified, %d removed%s",
        result.pages,
        result.added,
        result.modified,
        result.removed,
        " (first sync: full history)" if result.first_sync else "",
    )
    return result


def item_status(client: PlaidClient) -> dict:
    """Paste-safe facts about the linked Item from /item/get: codes and counts only."""
    item = client.post("/item/get").get("item") or {}
    error = item.get("error") or {}
    return {
        "institution_id": _code(item.get("institution_id")),
        "products": sorted(_code(p) for p in item.get("products") or []),
        "error_code": _code(error.get("error_code")) if error else "none",
    }
