"""Write spending totals for pipeline-monitor's charts after every daily run.

The format is pipeline-monitor's summary contract (its docs/summary-contract.md): series
of [time, category, number] points. Totals only, built from the contract marts: daily and
weekly net spend per category, and total net spend per month. Never a transaction,
merchant, description or ID; keys are the categories from `spend_categories.csv`, and
anything that isn't a plain category identifier is dropped.

The file stays on the Pi. pipeline-monitor's Mac app fetches it over a locked key and
keeps it in memory only. Nothing is written unless AMEX_SUMMARY_DIR is set (it is on the
Pi: /var/lib/pipeline-summary/amex). A failure here never fails the pipeline.
"""

import json
import logging
import math
import os
import re
from datetime import UTC, date, datetime
from pathlib import Path

from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset

from amex_pipeline.db import connect
from amex_pipeline.orchestration.resources import AmexData

log = logging.getLogger(__name__)

SUMMARY_DIR_ENV = "AMEX_SUMMARY_DIR"
PIPELINE = "amex"
SCHEMA_VERSION = 1
DAILY_DAYS = 90
WEEKLY_WEEKS = 52
MONTHLY_MONTHS = 24
MAX_POINTS = 5000  # the contract's limit per series
MAX_ABS_VALUE = 1e9
KEY_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}$")

DAILY_MART = "fct_daily_spend_by_category"
WEEKLY_MART = "fct_weekly_spend_by_category"
MONTHLY_MART = "fct_monthly_spend_by_category"

# Each query returns (time, category or null, net spend), oldest first. Zero rows are
# left out: the app treats a missing point as 0, and it keeps the file small.
QUERIES = {
    "daily_spend_by_category": (
        "day",
        f"""select spend_date, category, net_spend from marts.{DAILY_MART}
            where spend_date > (select max(spend_date) from marts.{DAILY_MART}) - {DAILY_DAYS}
              and net_spend <> 0
            order by 1, 2""",
    ),
    "weekly_spend_by_category": (
        "week",
        f"""select week_start, category, net_spend from marts.{WEEKLY_MART}
            where week_start > (select max(week_start) from marts.{WEEKLY_MART})
                               - {7 * WEEKLY_WEEKS}
              and net_spend <> 0
            order by 1, 2""",
    ),
    "monthly_spend": (
        "month",
        f"""select month_start, null, sum(net_spend) from marts.{MONTHLY_MART}
            group by 1
            order by 1 desc
            limit {MONTHLY_MONTHS}""",
    ),
}


def _point(t: object, key: object, value: object) -> list | None:
    """One contract point, or None if anything about it doesn't fit."""
    if not isinstance(t, date) or isinstance(t, datetime):
        return None
    if key is not None and not (isinstance(key, str) and KEY_RE.fullmatch(key)):
        return None
    try:
        number = round(float(value), 2)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or abs(number) > MAX_ABS_VALUE:
        return None
    return [t.isoformat(), key, number]


def build_summary(conn, now: datetime) -> tuple[dict, int]:
    """The summary document, and how many rows were dropped for not fitting the contract."""
    series, dropped = [], 0
    for name, (grain, sql) in QUERIES.items():
        rows = conn.execute(sql).fetchall()
        points = [p for p in (_point(*row) for row in rows) if p is not None]
        dropped += len(rows) - len(points)
        points.sort(key=lambda p: (p[0], p[1] or ""))
        series.append({"name": name, "grain": grain, "unit": "usd", "points": points[-MAX_POINTS:]})
    doc = {
        "schema_version": SCHEMA_VERSION,
        "pipeline": PIPELINE,
        "updated_at": now.isoformat(),
        "series": series,
    }
    return doc, dropped


def write_summary(directory: Path, doc: dict) -> Path:
    """Atomic write, mode 0640 (the folder's setgid group lets pipeline-monitor read it)."""
    path = directory / "summary.json"
    tmp = directory / "summary.json.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o640)
    try:
        os.fchmod(fd, 0o640)  # the services run with UMask=0077
        with os.fdopen(fd, "w", closefd=False) as handle:
            json.dump(doc, handle, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
    finally:
        os.close(fd)
    os.replace(tmp, path)
    return path


def summary_dir() -> Path | None:
    value = os.environ.get(SUMMARY_DIR_ENV)
    return Path(value) if value else None


@asset(
    key="pipeline_monitor_summary",
    group_name="monitor",
    deps=[AssetKey(DAILY_MART), AssetKey(WEEKLY_MART), AssetKey(MONTHLY_MART)],
    description=(
        "Spending totals for pipeline-monitor's charts (no transactions or merchants). "
        "Written only where AMEX_SUMMARY_DIR is set."
    ),
)
def pipeline_monitor_summary(context: AssetExecutionContext, amex: AmexData) -> MaterializeResult:
    directory = summary_dir()
    if directory is None:
        context.log.info("AMEX_SUMMARY_DIR isn't set: no summary written")
        return MaterializeResult(metadata={"written": False})
    try:
        # Same connection settings as the other steps: DuckDB won't mix read-only and
        # read-write connections to one file in one process, and dbt's stays open.
        # Only `select`s run here.
        with connect(amex.database()) as conn:
            doc, dropped = build_summary(conn, datetime.now(UTC))
        write_summary(directory, doc)
    except Exception as err:  # noqa: BLE001 - a chart summary must never break the pipeline
        log.warning("couldn't write the pipeline-monitor summary (%s)", type(err).__name__)
        return MaterializeResult(metadata={"written": False, "error": type(err).__name__})
    counts = {s["name"]: len(s["points"]) for s in doc["series"]}
    context.log.info("wrote the pipeline-monitor summary (%d points)", sum(counts.values()))
    return MaterializeResult(metadata={"written": True, "dropped": dropped, **counts})
