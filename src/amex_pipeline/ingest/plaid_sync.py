"""Load saved /transactions/sync pages into raw.plaid_transaction_events.

Each page's `added`, `modified` and `removed` records become one row each, in the order
Plaid sent them (file name, then position). dbt's staging model replays these events to
get the current state of every transaction, so the raw table is a full, append-only
history and reloading it is always safe.

Values are stored as text exactly as Plaid sent them; staging casts and tests them.
"""

import json
from pathlib import Path

import duckdb

from amex_pipeline import config
from amex_pipeline.errors import UserInputError

TABLE = "raw.plaid_transaction_events"
ACCOUNTS_TABLE = "raw.plaid_accounts"

# Transaction fields kept from Plaid's response (others are ignored).
FIELDS = [
    "account_id",
    "amount",
    "iso_currency_code",
    "date",
    "authorized_date",
    "authorized_datetime",
    "datetime",
    "name",
    "merchant_name",
    "merchant_entity_id",
    "pending",
    "pending_transaction_id",
    "payment_channel",
]
PFC_FIELDS = ["primary", "detailed", "confidence_level"]
ACCOUNT_FIELDS = ["account_id", "name", "official_name", "mask", "type", "subtype"]
CHANGE_TYPES = ("added", "modified", "removed")


def saved_files(sync_dir: Path) -> list[Path]:
    return sorted(sync_dir.glob("*.json"))


def _text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _read_page(path: Path) -> dict:
    try:
        page = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as err:
        raise UserInputError(
            f"could not read {path.name} ({type(err).__name__})",
            hint="delete the file and fetch again",
        ) from None
    missing = [k for k in CHANGE_TYPES if not isinstance(page.get(k), list)]
    if missing:
        raise UserInputError(f"{path.name} is not a sync page: missing {missing}")
    return page


def _event_rows(path: Path, page: dict) -> list[tuple]:
    rows = []
    for change in CHANGE_TYPES:
        for position, txn in enumerate(page[change]):
            if not isinstance(txn, dict) or not txn.get("transaction_id"):
                raise UserInputError(
                    f"{path.name}: a {change} record at position {position} has no transaction_id"
                )
            pfc = txn.get("personal_finance_category") or {}
            rows.append(
                (
                    path.name,
                    change,
                    position,
                    txn["transaction_id"],
                    *(_text(txn.get(f)) for f in FIELDS),
                    *(_text(pfc.get(f)) for f in PFC_FIELDS),
                )
            )
    return rows


def load_sync_pages(conn: duckdb.DuckDBPyConnection, sync_dir: Path) -> dict[str, int]:
    """Rebuild the raw tables from every saved page in sync_dir; return row counts."""
    files = saved_files(sync_dir)
    if not files:
        raise UserInputError(
            f"no saved sync pages in {config.show_path(sync_dir)}",
            hint="run `amex-pipeline fetch` (real data) or `generate-sample` (sample data)",
        )
    events, accounts = [], {}
    for path in files:
        page = _read_page(path)
        events.extend(_event_rows(path, page))
        for acct in page.get("accounts") or []:
            if isinstance(acct, dict) and acct.get("account_id"):
                accounts[acct["account_id"]] = tuple(_text(acct.get(f)) for f in ACCOUNT_FIELDS)

    columns = ["file_name", "change_type", "position", "transaction_id", *FIELDS,
               *(f"pfc_{f}" for f in PFC_FIELDS)]  # fmt: skip
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute(
        f"CREATE OR REPLACE TABLE {TABLE} ("
        + ", ".join(f"{c} {'INTEGER' if c == 'position' else 'VARCHAR'}" for c in columns)
        + ")"
    )
    if events:
        conn.executemany(f"INSERT INTO {TABLE} VALUES ({', '.join('?' * len(columns))})", events)
    conn.execute(
        f"CREATE OR REPLACE TABLE {ACCOUNTS_TABLE} ("
        + ", ".join(f"{c} VARCHAR" for c in ACCOUNT_FIELDS)
        + ")"
    )
    if accounts:
        conn.executemany(
            f"INSERT INTO {ACCOUNTS_TABLE} VALUES ({', '.join('?' * len(ACCOUNT_FIELDS))})",
            list(accounts.values()),
        )
    return {TABLE: len(events), ACCOUNTS_TABLE: len(accounts)}
