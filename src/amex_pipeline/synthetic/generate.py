"""Synthetic Plaid /transactions/sync responses for development, tests and CI.

Every value here is made up and generated from a fixed seed, so the committed files in
sample_data/ can be checked byte for byte against this generator (tests/test_generate.py).
The shapes follow Plaid's /transactions/sync response: pages of `added`, `modified` and
`removed`, with `personal_finance_category` on each transaction.

Edge cases the generator always includes, because the dbt models must handle them:
- pending transactions that later post under a new transaction_id (pending_transaction_id)
- transactions modified and removed in a later sync
- refunds (negative amounts at a merchant) and card payments (negative, not spending)
- a delivery app that Plaid files under restaurants, which only your rules can fix
- a merchant with no merchant_name and an unhelpful description (stays uncategorized)
- merchants Plaid can't place that generic keyword hints can (a gas station, a sushi bar)
- authorized_datetime (UTC) on most purchases, at merchant-typical local hours, and left
  out on the rest, so both known and 'unknown' time of day are exercised
"""

import datetime as dt
import json
import random
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo

DEFAULT_SEED = 20261122
DEFAULT_DAYS = 120
END_DATE = dt.date(2026, 10, 31)  # fixed, so output doesn't depend on today's date
ACCOUNT_ID = "acct_synthetic_0001"
PAGE_SIZE = 100  # small, so the sample exercises multi-page syncs
LOCAL_TZ = ZoneInfo("America/New_York")
TIME_SHARE = 0.75  # share of purchases that carry an authorized_datetime


@dataclass(frozen=True)
class Merchant:
    merchant_name: str | None
    description: str  # Plaid's `name`: the raw statement text
    pfc_primary: str
    pfc_detailed: str
    low: float
    high: float
    per_week: float  # average purchases per week
    channel: str = "in store"
    # Local hours of the purchase day this merchant is used at; () means no time is sent.
    # Hours 0-4 are after midnight, so late-night purchases keep their calendar day.
    hours: tuple[int, ...] = tuple(range(9, 21))


MERCHANTS = [
    Merchant("Whole Foods Market", "WHOLEFDS MKT #10234", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_GROCERIES", 25, 180, 1.2, hours=(10, 11, 12, 17, 18, 19, 20)),
    Merchant("Trader Joe's", "TRADER JOE S #552", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_GROCERIES", 20, 110, 0.8, hours=(11, 13, 16, 18)),
    # Plaid files delivery apps under restaurants; your rules move them to food_delivery.
    Merchant("DoorDash", "DD *DOORDASH SWEETGREEN", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_RESTAURANT", 18, 65, 1.5, "online",
             hours=(12, 19, 20, 21, 22, 23, 0)),
    Merchant("Uber Eats", "UBER *EATS PENDING", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_FAST_FOOD", 15, 55, 0.7, "online",
             hours=(13, 20, 22, 23, 0, 1)),
    Merchant("Starbucks", "STARBUCKS STORE 08812", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_COFFEE", 4, 12, 3.0, hours=(7, 8, 8, 9, 10, 14)),
    Merchant("Joe's Pizza", "JOES PIZZA BROADWAY", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_RESTAURANT", 12, 40, 0.6, hours=(12, 13, 19, 20)),
    Merchant("The Corner Tap", "CORNER TAP NYC", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_BEER_WINE_AND_LIQUOR", 20, 90, 0.5, hours=(19, 21, 22, 23, 0, 1)),
    Merchant("Uber", "UBER *TRIP", "TRANSPORTATION",
             "TRANSPORTATION_TAXIS_AND_RIDE_SHARES", 9, 45, 1.0, "online",
             hours=(8, 9, 18, 23, 0, 1, 2)),
    Merchant("Uniqlo", "UNIQLO USA 0123", "GENERAL_MERCHANDISE",
             "GENERAL_MERCHANDISE_CLOTHING_AND_ACCESSORIES", 30, 150, 0.25),
    Merchant("Zara", "ZARA USA 3301", "GENERAL_MERCHANDISE",
             "GENERAL_MERCHANDISE_CLOTHING_AND_ACCESSORIES", 40, 200, 0.15),
    Merchant("Amazon", "AMZN Mktp US*2K4", "GENERAL_MERCHANDISE",
             "GENERAL_MERCHANDISE_ONLINE_MARKETPLACES", 10, 120, 1.0, "online"),
    Merchant("Netflix", "NETFLIX.COM", "ENTERTAINMENT",
             "ENTERTAINMENT_TV_AND_MOVIES", 15.49, 15.49, 0.23, "online", hours=()),
    Merchant("Equinox", "EQUINOX #118", "PERSONAL_CARE",
             "PERSONAL_CARE_GYMS_AND_FITNESS_CENTERS", 260, 260, 0.23, hours=()),
    Merchant("CVS", "CVS/PHARMACY #04411", "MEDICAL",
             "MEDICAL_PHARMACIES_AND_SUPPLEMENTS", 6, 45, 0.4),
    Merchant("Delta", "DELTA AIR 0062", "TRAVEL", "TRAVEL_FLIGHTS", 180, 520, 0.05, "online"),
    Merchant("Shell", "SHELL OIL 57442118", "TRANSPORTATION", "TRANSPORTATION_GAS",
             30, 65, 0.5, hours=(7, 8, 17, 18)),
    # Plaid can't place these; generic keyword hints can ("sunoco" -> gas, "sushi").
    Merchant(None, "SUNOCO 0447", "GENERAL_SERVICES", "GENERAL_SERVICES_OTHER_GENERAL_SERVICES",
             25, 55, 0.2, hours=(7, 16, 19)),
    Merchant(None, "TST* BLUE RIBBON SUSHI", "FOOD_AND_DRINK",
             "FOOD_AND_DRINK_OTHER_FOOD_AND_DRINK", 40, 120, 0.3, hours=(19, 20, 21)),
    # No merchant_name and a vague description: neither rules nor Plaid can place it.
    Merchant(None, "SQ *ACME LLC", "GENERAL_SERVICES", "GENERAL_SERVICES_OTHER_GENERAL_SERVICES",
             10, 80, 0.3),
]  # fmt: skip

PAYMENT = Merchant(None, "ONLINE PAYMENT - THANK YOU", "LOAN_PAYMENTS",
                   "LOAN_PAYMENTS_CREDIT_CARD_PAYMENT", 0, 0, 0, "other", hours=())  # fmt: skip


def _id(rng: random.Random, prefix: str) -> str:
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    return prefix + "".join(rng.choice(alphabet) for _ in range(24))


def _authorized_datetime(rng, merchant: Merchant, day: dt.date) -> str | None:
    """A UTC timestamp at a local hour typical for the merchant, or None (no time sent)."""
    if not merchant.hours or rng.random() >= TIME_SHARE:
        return None
    local = dt.datetime.combine(day, dt.time(rng.choice(merchant.hours), rng.randrange(60)))
    utc = local.replace(tzinfo=LOCAL_TZ).astimezone(dt.UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def _txn(rng, merchant: Merchant, day: dt.date, amount: float, pending: bool, **extra) -> dict:
    # Purchases post 0-3 days after they're made: `authorized_date` is the purchase day.
    posted = day + dt.timedelta(days=0 if pending else rng.choice([0, 1, 1, 2, 3]))
    txn = {
        "transaction_id": _id(rng, "txn_"),
        "account_id": ACCOUNT_ID,
        "amount": round(amount, 2),
        "iso_currency_code": "USD",
        "unofficial_currency_code": None,
        "date": posted.isoformat(),
        "authorized_date": day.isoformat(),
        "authorized_datetime": _authorized_datetime(rng, merchant, day),  # often null
        "datetime": None,
        "name": merchant.description,
        "merchant_name": merchant.merchant_name,
        "merchant_entity_id": _id(rng, "ent_") if merchant.merchant_name else None,
        "pending": pending,
        "pending_transaction_id": None,
        "payment_channel": merchant.channel,
        "personal_finance_category": {
            "primary": merchant.pfc_primary,
            "detailed": merchant.pfc_detailed,
            "confidence_level": rng.choice(["VERY_HIGH", "HIGH", "MEDIUM"]),
        },
        "transaction_code": None,
    }
    txn.update(extra)
    return txn


def _transactions(rng: random.Random, days: int) -> list[dict]:
    start = END_DATE - dt.timedelta(days=days - 1)
    out = []
    for offset in range(days):
        day = start + dt.timedelta(days=offset)
        for m in MERCHANTS:
            if rng.random() < m.per_week / 7:
                amount = m.low if m.low == m.high else rng.uniform(m.low, m.high)
                out.append(_txn(rng, m, day, amount, pending=False))
        if day.day == 15:  # monthly card payment
            out.append(_txn(rng, PAYMENT, day, -rng.uniform(1500, 3500), pending=False))
    # A few refunds: negative amounts at a clothing store.
    clothing = [t for t in out if t["merchant_name"] in ("Uniqlo", "Zara")]
    for original in rng.sample(clothing, k=min(2, len(clothing))):
        day = dt.date.fromisoformat(original["authorized_date"]) + dt.timedelta(days=5)
        m = next(x for x in MERCHANTS if x.merchant_name == original["merchant_name"])
        out.append(_txn(rng, m, min(day, END_DATE), -original["amount"], pending=False))
    out.sort(key=lambda t: (t["date"], t["transaction_id"]))
    return out


def _pages(added, modified=(), removed=(), cursor_seed="c") -> list[dict]:
    pages, chunks = [], [added[i : i + PAGE_SIZE] for i in range(0, len(added), PAGE_SIZE)] or [[]]
    for i, chunk in enumerate(chunks):
        last = i == len(chunks) - 1
        pages.append(
            {
                "added": chunk,
                "modified": list(modified) if last else [],
                "removed": list(removed) if last else [],
                "next_cursor": f"synthetic-cursor-{cursor_seed}-{i + 1}",
                "has_more": not last,
                "transactions_update_status": "HISTORICAL_UPDATE_COMPLETE",
                "accounts": [
                    {
                        "account_id": ACCOUNT_ID,
                        "name": "Synthetic Rewards Card",
                        "official_name": "Synthetic Rewards Card",
                        "mask": "0000",
                        "type": "credit",
                        "subtype": "credit card",
                    }
                ],
            }
        )
    return pages


def build(days: int = DEFAULT_DAYS, seed: int = DEFAULT_SEED) -> dict[str, dict]:
    """Return {file name: sync page} for an initial sync and one incremental sync."""
    rng = random.Random(seed)
    txns = _transactions(rng, days)

    # Initial sync: everything except the last 3 days, plus 3 still-pending purchases.
    cutoff = (END_DATE - dt.timedelta(days=3)).isoformat()
    initial = [t for t in txns if t["date"] <= cutoff]
    later = [t for t in txns if t["date"] > cutoff]
    pending = []
    for t in later[:3]:
        p = dict(t, transaction_id=_id(rng, "txn_"), pending=True, date=t["authorized_date"])
        pending.append(p)
        t["pending_transaction_id"] = p["transaction_id"]  # posted version points back
    first = _pages(initial + pending, cursor_seed="a")

    # Incremental sync: new and posted transactions added, pending versions removed,
    # one earlier transaction modified (amount adjusted), one removed (reversed).
    changed = dict(initial[10], amount=round(initial[10]["amount"] + 1.5, 2))
    removed = [{"transaction_id": p["transaction_id"], "account_id": ACCOUNT_ID} for p in pending]
    removed.append({"transaction_id": initial[20]["transaction_id"], "account_id": ACCOUNT_ID})
    second = _pages(later, modified=[changed], removed=removed, cursor_seed="b")

    files = {}
    for run, pages in (("2026-10-28T140000Z", first), ("2026-11-01T140000Z", second)):
        for i, page in enumerate(pages, start=1):
            files[f"{run}-{i:03d}.json"] = page
    return files


def generate(out_dir: Path, days: int = DEFAULT_DAYS, seed: int = DEFAULT_SEED) -> dict[str, int]:
    """Write the sync pages to out_dir; return {file name: change records}."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*.json"):
        old.unlink()
    counts = {}
    for name, page in build(days, seed).items():
        (out_dir / name).write_text(json.dumps(page, indent=1) + "\n")
        counts[name] = len(page["added"]) + len(page["modified"]) + len(page["removed"])
    return counts
