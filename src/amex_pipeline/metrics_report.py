"""A self-contained HTML report of the spending metric marts, for you to open locally.

`amex-pipeline metrics-report` reads the marts read-only and writes one HTML file
(git-ignored data/reports/ by default, mode 0600). The page has inline CSS, inline SVG
charts and a small inline script for tooltips; a Content-Security-Policy blocks every
network request, so opening it never sends anything anywhere.

The report shows real amounts, so it's for your eyes: don't paste it or share it. Only
its path is logged. Every value placed in the page is HTML-escaped, including canonical
merchant names from your rules.
"""

import datetime as dt
import html
import logging
import os
import statistics
from dataclasses import dataclass
from pathlib import Path

from amex_pipeline import config
from amex_pipeline.db import connect
from amex_pipeline.errors import UserInputError

log = logging.getLogger(__name__)

DEFAULT_OUT = config.DATA_DIR / "reports" / "spend-metrics.html"

REQUIRED_TABLES = [
    "fct_category_spend_summary",
    "fct_weekly_spend_by_category",
    "fct_monthly_spend_by_category",
    "fct_spend_by_time_of_day",
    "fct_daily_spend_by_merchant",
    "fct_transactions",
]

DAYPARTS = ["morning", "afternoon", "evening", "late_night"]
DAYPART_LABELS = {
    "morning": "Morning",
    "afternoon": "Afternoon",
    "evening": "Evening",
    "late_night": "Late night",
    "unknown": "Unknown",
}
DAYPART_HOURS = {
    "morning": "5am–noon",
    "afternoon": "noon–5pm",
    "evening": "5–10pm",
    "late_night": "10pm–5am",
}
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
SOURCE_LABELS = {
    "rule": "Your rules",
    "plaid_detailed": "Plaid (detailed)",
    "keyword": "Keyword hints",
    "plaid_primary": "Plaid (broad guess)",
    "none": "Not placed",
}


def esc(value) -> str:
    return html.escape(str(value), quote=True)


def money(value, cents: bool = False) -> str:
    if value is None:
        return "–"
    value = float(value)
    sign = "−" if value < 0 else ""
    return f"{sign}${abs(value):,.2f}" if cents else f"{sign}${abs(value):,.0f}"


def pct(value) -> str:
    return "–" if value is None else f"{float(value) * 100:.0f}%"


NAMES = {"health_medical": "Health & medical", "home_utilities": "Home & utilities",
         "transport_other": "Other transport", "general_shopping": "Other shopping"}  # fmt: skip


def nice_name(category: str) -> str:
    return NAMES.get(category) or category.replace("_", " ").capitalize()


def nice_max(value: float) -> tuple[float, float]:
    """A round axis maximum at or above value, and its tick step (4 or 5 ticks)."""
    if value <= 0:
        return 1.0, 0.25
    magnitude = 10 ** (len(str(int(value))) - 1)
    for step in (0.1, 0.2, 0.25, 0.5, 1, 2, 2.5, 5, 10):
        s = step * magnitude
        if value / s <= 5:
            return s * -(-value // s), s
    return value, value / 4


def tick_label(value: float) -> str:
    return f"${value / 1000:,.0f}K" if value >= 10_000 else f"${value:,.0f}"


# --- data -----------------------------------------------------------------------------


@dataclass
class Period:
    start: dt.date
    days_in_data: int
    complete: bool
    net: float
    purchases: int


def _query(conn, sql: str) -> list[tuple]:
    return conn.execute(sql).fetchall()


def load_data(db_path: Path) -> dict:
    if not db_path.exists():
        raise UserInputError(
            f"no database at {config.show_path(db_path)}", hint="load data and run dbt build"
        )
    with connect(db_path, read_only=True) as conn:
        present = {r[0] for r in _query(conn, "select table_name from information_schema.tables "
                                               "where table_schema = 'marts'")}  # fmt: skip
        missing = [t for t in REQUIRED_TABLES if t not in present]
        if missing:
            raise UserInputError(
                f"the metric marts are missing: {missing}", hint="run `dbt build` first"
            )

        def periods(table: str, column: str) -> list[Period]:
            rows = _query(conn, f"""
                select {column}, any_value(days_in_data), bool_and(is_complete),
                       sum(net_spend), sum(purchase_count)
                from marts.{table} group by 1 order by 1""")  # fmt: skip
            return [Period(r[0], r[1], r[2], float(r[3]), int(r[4])) for r in rows]

        data = {
            "summary": _query(conn, """
                select category, category_group, purchase_count, net_spend, share_of_net_spend,
                       avg_purchase, avg_weekly_net_spend, avg_weekly_purchases,
                       avg_monthly_net_spend, complete_weeks, complete_months
                from marts.fct_category_spend_summary
                order by net_spend desc, category"""),
            "weeks": periods("fct_weekly_spend_by_category", "week_start"),
            "months": periods("fct_monthly_spend_by_category", "month_start"),
            "time_of_day": _query(conn, """
                select day_of_week, daypart, category, purchase_count, gross_spend, net_spend
                from marts.fct_spend_by_time_of_day"""),
            # Your rule's name where there is one, otherwise Plaid's merchant_name. This is
            # third-party text: it stays in this local report and is always escaped.
            "merchants": _query(conn, """
                select coalesce(canonical_merchant, merchant_name) as merchant,
                       mode(category), count(*) filter (where amount > 0), sum(amount),
                       bool_or(canonical_merchant is not null)
                from marts.fct_transactions
                where not is_pending and is_spend
                  and coalesce(canonical_merchant, merchant_name) is not null
                group by 1 order by 4 desc, 1 limit 15"""),
            # Aggregates only: how each purchase got its category.
            "sources": _query(conn, """
                select category_source, count(*), sum(amount)
                from marts.fct_transactions
                where not is_pending and is_spend and amount > 0
                group by 1 order by 2 desc"""),
            "range": _query(conn, """
                select min(spend_date), max(spend_date) from marts.fct_daily_spend_by_category
            """)[0],
        }  # fmt: skip
    return data


# --- charts (inline SVG) --------------------------------------------------------------


def column_chart(periods: list[Period], label_fmt: str, title: str, average: float | None) -> str:
    """Columns over time; partial periods are faint and marked, the average is a rule."""
    if not periods:
        return '<p class="empty">No data yet.</p>'
    width, height = 720, 240
    left, right, top, bottom = 56, 76, 16, 34  # right gutter holds the average label
    plot_w, plot_h = width - left - right, height - top - bottom
    top_value = max([p.net for p in periods] + [average or 0, 1])
    axis_max, step = nice_max(top_value)
    band = plot_w / len(periods)
    bar_w = min(24, band * 0.6)
    y = lambda v: top + plot_h - max(v, 0) / axis_max * plot_h  # noqa: E731

    parts = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{esc(title)}">']
    ticks = 0.0
    while ticks <= axis_max + 1e-9:
        ty = y(ticks)
        parts.append(f'<line class="grid" x1="{left}" x2="{width - right}" y1="{ty:.1f}" '
                     f'y2="{ty:.1f}"/><text class="tick" x="{left - 8}" y="{ty + 4:.1f}" '
                     f'text-anchor="end">{tick_label(ticks)}</text>')  # fmt: skip
        ticks += step
    label_every = max(1, round(len(periods) / 8))
    for i, p in enumerate(periods):
        cx = left + band * i + band / 2
        x0, h = cx - bar_w / 2, max(plot_h * max(p.net, 0) / axis_max, 0)
        r = min(4, h / 2, bar_w / 2)
        bottom_y = top + plot_h
        path = (f"M{x0:.1f},{bottom_y:.1f} V{bottom_y - h + r:.1f} "
                f"Q{x0:.1f},{bottom_y - h:.1f} {x0 + r:.1f},{bottom_y - h:.1f} "
                f"H{x0 + bar_w - r:.1f} Q{x0 + bar_w:.1f},{bottom_y - h:.1f} "
                f"{x0 + bar_w:.1f},{bottom_y - h + r:.1f} V{bottom_y:.1f} Z")  # fmt: skip
        partial = "" if p.complete else f" · partial ({p.days_in_data} days, not in average)"
        tip = (
            f"{p.start.strftime(label_fmt)}: {money(p.net, True)} net · "
            f"{p.purchases} purchases{partial}"
        )
        cls = "col" if p.complete else "col partial"
        parts.append(f'<g class="hit" data-tip="{esc(tip)}"><rect x="{cx - band / 2:.1f}" '
                     f'y="{top}" width="{band:.1f}" height="{plot_h}" fill="transparent"/>'
                     f'<path class="{cls}" d="{path}"/></g>')  # fmt: skip
        if i % label_every == 0:
            label = esc(p.start.strftime(label_fmt))
            parts.append(f'<text class="tick" x="{cx:.1f}" y="{height - 12}" '
                         f'text-anchor="middle">{label}</text>')  # fmt: skip
    if average is not None:
        ay = y(average)
        parts.append(f'<line class="avg" x1="{left}" x2="{width - right}" y1="{ay:.1f}" '
                     f'y2="{ay:.1f}"/><text class="avg-label" x="{width - right + 6}" '
                     f'y="{ay + 4:.1f}">avg {money(average)}</text>')  # fmt: skip
    parts.append(f'<line class="axis" x1="{left}" x2="{width - right}" y1="{top + plot_h}" '
                 f'y2="{top + plot_h}"/></svg>')  # fmt: skip
    return "".join(parts)


def hbar_chart(
    rows: list[tuple[str, float, str]],
    title: str,
    width: int = 720,
    label_w: int = 150,
    fmt=money,
) -> str:
    """Ranked horizontal bars: (label, value, tooltip); value labels at the tips."""
    rows = [r for r in rows if r[1] > 0]
    if not rows:
        return '<p class="empty">No data yet.</p>'
    value_w, row_h, bar_h = 70, 30, 16
    plot_w = width - label_w - value_w
    height = row_h * len(rows) + 8
    top_value = max(r[1] for r in rows)
    parts = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{esc(title)}">']
    for i, (label, value, tip) in enumerate(rows):
        yy = 4 + i * row_h
        w = max(plot_w * value / top_value, 2)
        r = min(4, w / 2)
        by = yy + (row_h - bar_h) / 2
        x0 = label_w
        path = (f"M{x0},{by:.1f} H{x0 + w - r:.1f} Q{x0 + w:.1f},{by:.1f} {x0 + w:.1f},"
                f"{by + r:.1f} V{by + bar_h - r:.1f} Q{x0 + w:.1f},{by + bar_h:.1f} "
                f"{x0 + w - r:.1f},{by + bar_h:.1f} H{x0} Z")  # fmt: skip
        parts.append(f'<g class="hit" data-tip="{esc(tip)}"><rect x="0" y="{yy}" '
                     f'width="{width}" height="{row_h}" fill="transparent"/>'
                     f'<text class="row-label" x="{label_w - 10}" y="{yy + row_h / 2 + 4:.1f}" '
                     f'text-anchor="end">{esc(label)}</text><path class="bar" d="{path}"/>'
                     f'<text class="value" x="{x0 + w + 8:.1f}" y="{yy + row_h / 2 + 4:.1f}">'
                     f'{fmt(value)}</text></g>')  # fmt: skip
    parts.append("</svg>")
    return "".join(parts)


def heat_table(
    row_labels: list[str],
    col_labels: list[str],
    cells: list[list[tuple[float, str, str]]],
    caption: str,
) -> str:
    """A table whose cells are shaded by share (0-1): (share, text, tooltip)."""
    head = "".join(f"<th scope='col'>{c}</th>" for c in col_labels)
    body = []
    for label, row in zip(row_labels, cells, strict=True):
        tds = []
        for share, text, tip in row:
            level = 0 if share <= 0 else min(6, 1 + int(share * 6))
            tds.append(f'<td class="heat h{level}" data-tip="{esc(tip)}">{esc(text)}</td>')
        body.append(f"<tr><th scope='row'>{esc(label)}</th>{''.join(tds)}</tr>")
    return (f'<table class="heatmap"><caption>{esc(caption)}</caption><thead><tr><th></th>'
            f"{head}</tr></thead><tbody>{''.join(body)}</tbody></table>")  # fmt: skip


# --- page -----------------------------------------------------------------------------


def _tile(label: str, value: str, note: str) -> str:
    return (f'<div class="tile"><div class="tile-label">{esc(label)}</div>'
            f'<div class="tile-value">{esc(value)}</div>'
            f'<div class="tile-note">{esc(note)}</div></div>')  # fmt: skip


def _avg(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def render(data: dict, generated_at: dt.datetime) -> str:
    summary = data["summary"]
    weeks, months = data["weeks"], data["months"]
    first_day, last_day = data["range"]
    complete_weeks = [p.net for p in weeks if p.complete]
    complete_months = [p.net for p in months if p.complete]
    avg_week, avg_month = _avg(complete_weeks), _avg(complete_months)
    total_net = sum(float(r[3]) for r in summary)
    purchases = sum(int(r[2]) for r in summary)
    days = (last_day - first_day).days + 1 if first_day else 0

    tod = data["time_of_day"]
    tod_purchases = sum(r[3] for r in tod)
    unknown = sum(r[3] for r in tod if r[1] == "unknown")
    timed = tod_purchases - unknown
    known_share = timed / tod_purchases if tod_purchases else 0

    median_week = statistics.median(complete_weeks) if complete_weeks else None
    tiles = "".join([
        _tile("Average week", money(avg_week),
              f"over {len(complete_weeks)} complete weeks"),
        _tile("Typical week", money(median_week),
              "median: half the weeks were below this"),
        _tile("Average month", money(avg_month),
              f"over {len(complete_months)} complete months" if complete_months
              else "no complete month yet"),
        _tile("Net spend", money(total_net), f"{days} days · {purchases} purchases"),
        _tile("Average purchase",
              money(sum(float(r[5] or 0) * int(r[2]) for r in summary) / purchases
                    if purchases else None, cents=True),
              f"{purchases / (days / 7):.1f} purchases a week" if days else ""),
        _tile("Time of day known", pct(known_share),
              f"{timed} of {tod_purchases} purchases have a real time"),
    ])  # fmt: skip

    # Category ranking by average week, plus the full table.
    by_week = sorted(
        ((nice_name(r[0]), float(r[6] or 0),
          f"{nice_name(r[0])}: {money(r[6], True)} a week · {money(r[8], True)} a month · "
          f"{r[2]} purchases, avg {money(r[5], True)}") for r in summary),
        key=lambda x: -x[1],
    )  # fmt: skip
    table_rows = "".join(
        f"<tr><th scope='row'>{esc(nice_name(r[0]))}</th><td>{esc(r[1])}</td>"
        f"<td>{money(r[6], True)}</td><td>{money(r[8], True)}</td><td>{pct(r[4])}</td>"
        f"<td>{r[2]}</td><td>{float(r[7] or 0):.1f}</td><td>{money(r[5], True)}</td>"
        f"<td>{money(r[3], True)}</td></tr>"
        for r in summary if r[2] or float(r[3])
    )  # fmt: skip

    # Time of day: categories (top 8 by timed purchases) x dayparts, share of each row.
    timed_rows = [r for r in tod if r[1] != "unknown"]
    cat_counts: dict[str, int] = {}
    for r in timed_rows:
        cat_counts[r[2]] = cat_counts.get(r[2], 0) + r[3]
    top_cats = sorted(cat_counts, key=lambda c: (-cat_counts[c], c))[:8]
    cat_cells = []
    for cat in top_cats:
        row = []
        for part in DAYPARTS:
            n = sum(r[3] for r in timed_rows if r[2] == cat and r[1] == part)
            share = n / cat_counts[cat] if cat_counts[cat] else 0
            row.append((share, pct(share) if n else "",
                        f"{nice_name(cat)}, {DAYPART_LABELS[part].lower()}: {n} of "
                        f"{cat_counts[cat]} timed purchases"))  # fmt: skip
        cat_cells.append(row)
    daypart_cols = [f"{DAYPART_LABELS[p]}<span class='sub'>{DAYPART_HOURS[p]}</span>"
                    for p in DAYPARTS]  # fmt: skip

    # Day of week x daypart (unknown included), share of all purchases.
    dow_counts = {(d, part): sum(r[3] for r in tod if r[0] == d and r[1] == part)
                  for d in range(1, 8) for part in [*DAYPARTS, "unknown"]}  # fmt: skip
    busiest = max(dow_counts.values(), default=0) or 1
    dow_cells = []
    for d in range(1, 8):
        row = []
        for part in [*DAYPARTS, "unknown"]:
            n = dow_counts[(d, part)]
            spend = sum(float(r[4]) for r in tod if r[0] == d and r[1] == part)
            row.append((n / busiest * 0.99, str(n) if n else "",
                        f"{DAYS[d - 1]}, {DAYPART_LABELS[part].lower()}: {n} purchases, "
                        f"{money(spend, True)}"))  # fmt: skip
        dow_cells.append(row)
    dow_cols = [*daypart_cols, "Unknown<span class='sub'>no time sent</span>"]

    dow_spend = []
    for d in range(1, 8):
        spend = sum(float(r[5]) for r in tod if r[0] == d)
        n = sum(r[3] for r in tod if r[0] == d)
        dow_spend.append((DAYS[d - 1], spend, f"{DAYS[d - 1]}: {money(spend, True)} net, "
                          f"{n} purchases over the whole range"))  # fmt: skip

    merchants = "".join(
        f"<tr><th scope='row'>{esc(m[0])}{'' if m[4] else ' <span class="tag">Plaid</span>'}"
        f"</th><td>{esc(nice_name(m[1] or ''))}</td>"
        f"<td>{int(m[2])}</td><td>{money(m[3], True)}</td></tr>"
        for m in data["merchants"]
    )
    source_total = sum(int(s[1]) for s in data["sources"]) or 1
    sources = "".join(
        f"<tr><th scope='row'>{esc(SOURCE_LABELS.get(s[0], s[0]))}</th><td>{int(s[1])}</td>"
        f"<td>{pct(int(s[1]) / source_total)}</td><td>{money(s[2], True)}</td></tr>"
        for s in data["sources"]
    )

    if not timed:
        time_section = (
            '<p class="note">Your card issuer sends no real purchase times (only a '
            "date, or a placeholder of midnight UTC), so time of day can't be shown. "
            "The day-of-week views below still work.</p>")  # fmt: skip
        dow_title, dow_desc = "Purchases by day of week", "Number of purchases over the range."
        dow_counts_by_day = [
            (DAYS[d - 1], float(sum(r[3] for r in tod if r[0] == d)),
             f"{DAYS[d - 1]}: {sum(r[3] for r in tod if r[0] == d)} purchases")
            for d in range(1, 8)
        ]  # fmt: skip
        dow_block = hbar_chart(dow_counts_by_day, dow_title, width=400, label_w=44,
                               fmt=lambda v: f"{v:,.0f}")  # fmt: skip
    else:
        note = ""
        if known_share < 0.5:
            note = (f'<p class="note">Only {pct(known_share)} of purchases came with a time '
                    "from the card issuer, so the split below describes that subset, not all "
                    "spending.</p>")  # fmt: skip
        time_section = note + heat_table(
            [nice_name(c) for c in top_cats], daypart_cols, cat_cells,
            "Share of each category's timed purchases by time of day")  # fmt: skip
        dow_title = "Day of week × time of day"
        dow_desc = ("Number of purchases; darker is more. Days are purchase dates, so a 1am "
                    "purchase counts on the day it happened.")  # fmt: skip
        dow_block = heat_table(DAYS, dow_cols, dow_cells, "Purchases by day of week and time")

    range_text = f"{first_day:%b %-d, %Y} – {last_day:%b %-d, %Y}" if first_day else "no data"
    return PAGE.format(
        range_text=esc(range_text),
        generated=esc(generated_at.strftime("%b %-d, %Y %H:%M")),
        tiles=tiles,
        weekly=column_chart(weeks, "%b %-d", "Net spend per week", avg_week),
        monthly=column_chart(months, "%b %Y", "Net spend per month", avg_month),
        categories=hbar_chart(by_week, "Average weekly spend by category"),
        table_rows=table_rows,
        time_section=time_section,
        dow_title=esc(dow_title),
        dow_desc=esc(dow_desc),
        dow_block=dow_block,
        dow_spend=hbar_chart(dow_spend, "Net spend by day of week", width=400, label_w=44),
        merchants=merchants or "<tr><td colspan='4'>No merchant names yet.</td></tr>",
        sources=sources,
    )  # fmt: skip


def write_report(db_path: Path, out: Path) -> Path:
    page = render(load_data(db_path), dt.datetime.now())
    out.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(page)
    os.chmod(out, 0o600)  # also when the file already existed with wider permissions
    log.info("wrote the spend metrics report to %s", config.show_path(out))
    log.info("it shows real amounts: open it yourself, don't paste or share it")
    return out


PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy"
      content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>Card spending metrics</title>
<style>
:root {{
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff; --ink: #191919; --ink-2: #666666;
  --grid: #e7e7e7; --axis: #c2c2c2; --border: rgba(11,11,11,0.10);
  --series: #257de0; --avg: #191919;
  --h1: #e3effd; --h2: #cce3fd; --h3: #9dc8f7; --h4: #6aabf1; --h5: #338ced; --h6: #1b64be;
  --h-ink-strong: #ffffff;
}}
@media (prefers-color-scheme: dark) {{
  :root {{
    color-scheme: dark;
    --page: #0b0b0b; --surface: #191919; --ink: #efefef; --ink-2: #9c9c9c;
    --grid: #303030; --axis: #474747; --border: rgba(255,255,255,0.10);
    --series: #338ced; --avg: #efefef;
    --h1: #1c2a3b; --h2: #0e3d7e; --h3: #0f4a96; --h4: #1757ac; --h5: #2370cd;
    --h6: #519ced; --h-ink-strong: #ffffff;
  }}
}}
* {{ box-sizing: border-box; }}
body {{ margin: 0; background: var(--page); color: var(--ink);
  font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }}
main {{ max-width: 1040px; margin: 0 auto; padding: 32px 20px 64px; }}
h1 {{ font-size: 24px; margin: 0 0 4px; font-weight: 650; }}
h2 {{ font-size: 16px; margin: 0 0 2px; font-weight: 600; }}
.sub-head {{ color: var(--ink-2); margin: 0 0 16px; }}
.private {{ color: var(--ink-2); font-size: 12px; margin: 0 0 24px; }}
.tiles {{ display: grid; grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px; margin-bottom: 16px; }}
.tile, .card {{ background: var(--surface); border: 1px solid var(--border);
  border-radius: 12px; }}
.tile {{ padding: 14px 16px; }}
.tile-label {{ color: var(--ink-2); font-size: 12px; }}
.tile-value {{ font-size: 26px; font-weight: 600; margin: 2px 0; }}
.tile-note {{ color: var(--ink-2); font-size: 12px; }}
.card {{ padding: 18px 20px; margin-bottom: 16px; }}
.card p.desc {{ color: var(--ink-2); margin: 0 0 12px; font-size: 13px; }}
.grid2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
@media (max-width: 860px) {{ .grid2 {{ grid-template-columns: 1fr; }} }}
@media (max-width: 600px) {{ .tiles {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }} }}
.grid2 .card {{ margin-bottom: 0; }}
svg {{ width: 100%; height: auto; display: block; overflow: visible; }}
.grid {{ stroke: var(--grid); stroke-width: 1; }}
.axis {{ stroke: var(--axis); stroke-width: 1; }}
.tick {{ fill: var(--ink-2); font-size: 11px; font-variant-numeric: tabular-nums; }}
.col, .bar {{ fill: var(--series); }}
.col.partial {{ fill-opacity: 0.35; }}
.avg {{ stroke: var(--avg); stroke-width: 1; opacity: 0.55; }}
.avg-label {{ fill: var(--ink); font-size: 11px; font-weight: 600; }}
.row-label {{ fill: var(--ink); font-size: 12px; }}
.value {{ fill: var(--ink-2); font-size: 12px; font-variant-numeric: tabular-nums; }}
.hit:hover .col, .hit:hover .bar {{ fill-opacity: 0.8; }}
.hit:hover .col.partial {{ fill-opacity: 0.5; }}
.legend {{ display: flex; gap: 16px; color: var(--ink-2); font-size: 12px; margin-top: 6px; }}
.sw {{ display: inline-block; width: 10px; height: 10px; border-radius: 2px;
  background: var(--series); margin-right: 6px; vertical-align: -1px; }}
.sw.partial {{ opacity: 0.35; }}
table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
caption {{ text-align: left; color: var(--ink-2); font-size: 12px; padding-bottom: 6px; }}
th, td {{ padding: 7px 8px; border-bottom: 1px solid var(--grid); text-align: right;
  font-variant-numeric: tabular-nums; }}
th[scope=row], thead th:first-child {{ text-align: left; font-weight: 500; }}
thead th {{ color: var(--ink-2); font-weight: 500; font-size: 12px; vertical-align: bottom; }}
.sub {{ display: block; font-size: 11px; color: var(--ink-2); font-weight: 400; }}
.heatmap thead th {{ text-align: center; }}
.heatmap td {{ text-align: center; border: 2px solid var(--surface); border-radius: 4px;
  min-width: 64px; }}
.heat.h0 {{ background: transparent; }}
.heat.h1 {{ background: var(--h1); }} .heat.h2 {{ background: var(--h2); }}
.heat.h3 {{ background: var(--h3); }}
.heat.h4 {{ background: var(--h4); color: var(--h-ink-strong); }}
.heat.h5 {{ background: var(--h5); color: var(--h-ink-strong); }}
.heat.h6 {{ background: var(--h6); color: var(--h-ink-strong); }}
.note {{ background: var(--page); border-radius: 8px; padding: 8px 12px; font-size: 13px;
  color: var(--ink-2); }}
.empty {{ color: var(--ink-2); }}
.tag {{ font-size: 11px; color: var(--ink-2); border: 1px solid var(--border);
  border-radius: 4px; padding: 0 4px; margin-left: 6px; font-weight: 400; }}
details summary {{ cursor: pointer; color: var(--ink-2); font-size: 13px; margin-top: 8px; }}
#tip {{ position: fixed; pointer-events: none; background: var(--ink); color: var(--surface);
  padding: 6px 10px; border-radius: 6px; font-size: 12px; max-width: 320px; display: none;
  z-index: 10; }}
@media (forced-colors: active) {{ .col, .bar {{ fill: CanvasText; }} }}
</style>
</head>
<body>
<main>
<h1>Card spending metrics</h1>
<p class="sub-head">{range_text} · posted purchases, refunds netted, card payments and
transfers left out</p>
<p class="private">Generated {generated} on this machine. Shows real amounts: for your eyes
only, don't share it.</p>

<div class="tiles">{tiles}</div>

<div class="card">
<h2>Spend per week</h2>
<p class="desc">Weeks start on Monday. Faded weeks are partial (the ends of the data) and
are left out of the average.</p>
{weekly}
<div class="legend"><span><i class="sw"></i>Complete week</span>
<span><i class="sw partial"></i>Partial week</span></div>
</div>

<div class="card">
<h2>Spend per month</h2>
<p class="desc">Faded months are partial and left out of the average.</p>
{monthly}
</div>

<div class="card">
<h2>Average weekly spend by category</h2>
<p class="desc">Mean over complete weeks, counting weeks with no spend as zero. Hover for
the monthly average and typical purchase.</p>
{categories}
<details><summary>All categories as a table</summary>
<table>
<thead><tr><th>Category</th><th>Group</th><th>Avg / week</th><th>Avg / month</th>
<th>Share</th><th>Purchases</th><th>Per week</th><th>Avg purchase</th><th>Net total</th>
</tr></thead>
<tbody>{table_rows}</tbody>
</table>
</details>
</div>

<div class="card">
<h2>When you spend</h2>
<p class="desc">Local time from the card issuer's authorization time.</p>
{time_section}
</div>

<div class="grid2">
<div class="card">
<h2>{dow_title}</h2>
<p class="desc">{dow_desc}</p>
{dow_block}
</div>
<div class="card">
<h2>Net spend by day of week</h2>
<p class="desc">Totals over the whole range.</p>
{dow_spend}
</div>
</div>

<div class="grid2" style="margin-top:16px">
<div class="card">
<h2>Top merchants</h2>
<p class="desc">By net spend. Names come from your rules; ones marked Plaid have no rule
yet, so they show Plaid's merchant name and category.</p>
<table><thead><tr><th>Merchant</th><th>Category</th><th>Purchases</th><th>Net</th></tr>
</thead><tbody>{merchants}</tbody></table>
</div>
<div class="card">
<h2>How purchases were categorized</h2>
<p class="desc">Your rules first, then Plaid's specific category, then keyword hints, then
Plaid's catch-all codes (counted as Plaid detailed), then Plaid's broad guess. Run
<code>review-merchants</code> to write rules for the biggest gaps.</p>
<table><thead><tr><th>Source</th><th>Purchases</th><th>Share</th><th>Spend</th></tr>
</thead><tbody>{sources}</tbody></table>
</div>
</div>
</main>
<div id="tip" role="tooltip"></div>
<script>
(function () {{
  var tip = document.getElementById("tip");
  document.addEventListener("mousemove", function (e) {{
    var el = e.target.closest ? e.target.closest("[data-tip]") : null;
    if (!el) {{ tip.style.display = "none"; return; }}
    tip.textContent = el.getAttribute("data-tip");
    tip.style.display = "block";
    var x = e.clientX + 14, y = e.clientY + 14;
    if (x + tip.offsetWidth > window.innerWidth - 8) x = e.clientX - tip.offsetWidth - 14;
    if (y + tip.offsetHeight > window.innerHeight - 8) y = e.clientY - tip.offsetHeight - 14;
    tip.style.left = x + "px"; tip.style.top = y + "px";
  }});
}})();
</script>
</body>
</html>
"""
