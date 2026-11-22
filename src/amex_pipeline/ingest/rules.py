"""Load your merchant -> category rules into raw.category_rules.

Real rules list the places you shop, so they live in data/labels/category_rules.csv
(git-ignored); sample_data/category_rules.csv is a synthetic example. Errors name the
row number and column only, never a cell's value.

Columns:
  priority            lower wins when several rules match
  match_field         merchant_name (Plaid's cleaned name) or description (raw statement text)
  pattern             case-insensitive text the field must contain
  category            one of transform/seeds/spend_categories.csv (checked by dbt)
  canonical_merchant  the merchant name the analysis sees, e.g. "DoorDash"
"""

import csv
from pathlib import Path

import duckdb

from amex_pipeline import config
from amex_pipeline.errors import UserInputError

TABLE = "raw.category_rules"
COLUMNS = ["priority", "match_field", "pattern", "category", "canonical_merchant"]
MATCH_FIELDS = {"merchant_name", "description"}


def _check_row(row_number: int, row: dict) -> tuple:
    where = f"category rules row {row_number}"
    for column in COLUMNS:
        if not (row.get(column) or "").strip():
            raise UserInputError(f"{where}: {column} is empty")
    try:
        priority = int(row["priority"])
    except ValueError:
        raise UserInputError(f"{where}: priority is not a whole number") from None
    if row["match_field"].strip() not in MATCH_FIELDS:
        raise UserInputError(f"{where}: match_field must be one of {sorted(MATCH_FIELDS)}")
    if len(row["pattern"].strip()) < 3:
        raise UserInputError(f"{where}: pattern is shorter than 3 characters (too broad)")
    return (priority, *(row[c].strip() for c in COLUMNS[1:]))


def load_rules(conn: duckdb.DuckDBPyConnection, rules_file: Path) -> dict[str, int]:
    if not rules_file.exists():
        raise UserInputError(
            f"no category rules at {config.show_path(rules_file)}",
            hint="copy sample_data/category_rules.csv there and edit it for your merchants",
        )
    with rules_file.open(newline="") as f:
        reader = csv.DictReader(f)
        missing = [c for c in COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise UserInputError(f"{config.show_path(rules_file)} is missing columns {missing}")
        rows = [_check_row(n, row) for n, row in enumerate(reader, start=2)]

    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute(
        f"CREATE OR REPLACE TABLE {TABLE} (priority INTEGER, match_field VARCHAR, "
        "pattern VARCHAR, category VARCHAR, canonical_merchant VARCHAR)"
    )
    if rows:
        conn.executemany(f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?)", rows)
    return {TABLE: len(rows)}
