"""Two looks at categorization quality, one safe to share and one for your eyes only.

`category-stats` logs counts and Plaid's category codes only (no amounts, merchants,
descriptions or dates), so its output is safe to paste. Plaid codes are checked against
Plaid's format before printing, since they come from outside.

`review-merchants` shows merchant names and statement text so you can write rules in
data/labels/category_rules.csv. That is personal data: it goes straight to your terminal
with print(), never through the logger, so it never reaches pipeline.log or a journal.
"""

import logging
import re
from pathlib import Path

from amex_pipeline import config
from amex_pipeline.db import connect
from amex_pipeline.errors import UserInputError

log = logging.getLogger(__name__)

PLAID_CODE = re.compile(r"^[A-Z][A-Z_]{2,79}$")
POSTED_SPEND = "not is_pending and is_spend and amount > 0"


def _open(db_path: Path):
    if not db_path.exists():
        raise UserInputError(f"no database at {config.show_path(db_path)}")
    conn = connect(db_path, read_only=True)
    tables = {r[0] for r in conn.execute(
        "select table_name from information_schema.tables where table_schema = 'marts'"
    ).fetchall()}  # fmt: skip
    if "fct_transactions" not in tables:
        conn.close()
        raise UserInputError("marts.fct_transactions is missing", hint="run `dbt build` first")
    return conn


def _code(value) -> str:
    return value if isinstance(value, str) and PLAID_CODE.match(value) else "(unrecognized)"


def category_stats(db_path: Path) -> None:
    with _open(db_path) as conn:
        total, with_time, midnight = conn.execute(f"""
            select count(*),
                   count(authorized_at),
                   count(*) filter (where cast(timezone('UTC', authorized_at) as time)
                                          = time '00:00:00')
            from marts.fct_transactions where {POSTED_SPEND}""").fetchone()  # fmt: skip
        sources = conn.execute(f"""
            select category_source, count(*) from marts.fct_transactions
            where {POSTED_SPEND} group by 1 order by 2 desc""").fetchall()  # fmt: skip
        categories = conn.execute(f"""
            select category, count(*) from marts.fct_transactions
            where {POSTED_SPEND} group by 1 order by 2 desc, 1""").fetchall()  # fmt: skip
        guesses = conn.execute(f"""
            select category_source, pfc_detailed, category, count(*)
            from marts.fct_transactions
            where {POSTED_SPEND} and category_source <> 'rule'
              and (category_source in ('plaid_primary', 'none')
                   or category in ('general_shopping', 'uncategorized', 'services'))
            group by all order by 4 desc limit 20""").fetchall()  # fmt: skip

    log.info("posted purchases: %d", total)
    log.info(
        "purchase times: %d have authorized_datetime, %d of them exactly midnight UTC "
        "(placeholders, treated as no time)", with_time, midnight,
    )  # fmt: skip
    log.info("how purchases were categorized:")
    for source, n in sources:
        log.info("  %-15s %5d", _code(source.upper()).lower(), n)
    log.info("purchases per category:")
    for category, n in categories:
        log.info("  %-18s %5d", _code(category.upper()).lower(), n)
    log.info("broad or catch-all placements (source, Plaid detailed code -> category):")
    for source, pfc, category, n in guesses:
        log.info("  %5d  %-14s %s -> %s", n, _code(source.upper()).lower(), _code(pfc),
                 _code(category.upper()).lower())  # fmt: skip


def review_merchants(db_path: Path, limit: int) -> None:
    with _open(db_path) as conn:
        rows = conn.execute(f"""
            select coalesce(merchant_name, description) as name,
                   merchant_name is null as from_description,
                   count(*), mode(category), mode(category_source)
            from marts.fct_transactions
            where {POSTED_SPEND} and category_source <> 'rule'
            group by 1, 2 order by 3 desc, 1 limit ?""", [limit]).fetchall()  # fmt: skip

    # print(), not log: merchant names must never reach a log file.
    print("PRIVATE: merchant names from your card. For writing rules; don't paste or share.")
    print(f"Top {len(rows)} merchants with no rule yet (purchase count, current category):\n")
    for name, from_description, n, category, source in rows:
        field = "description" if from_description else "merchant_name"
        print(f"  {n:4d}  {category:<18} ({source:<14}) {field:<13} {name}")
    print(
        "\nTo fix one, add a line to data/labels/category_rules.csv, e.g.\n"
        "  20,merchant_name,<part of the name>,<category>,<name to show>\n"
        "then load and dbt build. Categories: transform/seeds/spend_categories.csv"
    )
