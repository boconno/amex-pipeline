"""dbt build (models, seeds, data tests and unit tests) on the synthetic sample."""

import duckdb

from amex_pipeline.cli import load_into
from amex_pipeline.dbt_runner import run_dbt


def test_dbt_build_on_sample_passes(tmp_path):
    db = tmp_path / "sample.duckdb"
    load_into(db, "sample")
    run_dbt(db, ["build"], verbose=False, load_hint="")  # raises if anything fails

    con = duckdb.connect(str(db))  # same settings as dbt-duckdb's open connection
    days, cats, rows = con.execute(
        "select count(distinct spend_date), count(distinct category), count(*) "
        "from marts.fct_daily_spend_by_category"
    ).fetchone()
    assert rows == days * cats  # dense: every day x every category
    # Card payments are never spending, and nothing pending reaches the contract marts.
    assert con.execute(
        "select count(*) from marts.fct_daily_spend_by_category where category = 'card_payment'"
    ).fetchone() == (0,)
    delivery = con.execute(
        "select sum(purchase_count) from marts.fct_daily_spend_by_category "
        "where category = 'food_delivery'"
    ).fetchone()[0]
    assert delivery > 0  # rules moved delivery apps out of Plaid's restaurant category


def test_metric_marts_reconcile_on_sample(tmp_path):
    db = tmp_path / "sample.duckdb"
    load_into(db, "sample")
    run_dbt(db, ["build"], verbose=False, load_hint="")
    con = duckdb.connect(str(db))
    one = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731

    # Weekly, monthly, summary and time-of-day totals all equal the daily total.
    daily = one("select sum(net_spend) from marts.fct_daily_spend_by_category")
    for mart in ("fct_weekly_spend_by_category", "fct_monthly_spend_by_category",
                 "fct_category_spend_summary", "fct_spend_by_time_of_day"):  # fmt: skip
        assert one(f"select sum(net_spend) from marts.{mart}") == daily, mart

    # Averages use complete periods only; summed over categories they give the overall mean.
    assert (
        one(
            "select abs(sum(avg_weekly_net_spend) - (select avg(t) from (select sum(net_spend) t "
            "from marts.fct_weekly_spend_by_category where is_complete group by week_start))) "
            "from marts.fct_category_spend_summary"
        )
        < 0.05
    )
    assert one("select count(*) from marts.fct_weekly_spend_by_category where is_complete "
               "and days_in_data <> 7") == 0  # fmt: skip
    shares = "select round(sum(share_of_net_spend), 6) from marts.fct_category_spend_summary"
    assert one(shares) == 1

    # Gas comes from Plaid's code and from keyword hints; some times are known, some not.
    sources = {r[0] for r in con.execute(
        "select distinct category_source from marts.fct_transactions where category = 'gas'"
    ).fetchall()}  # fmt: skip
    assert sources == {"plaid_detailed", "keyword"}
    dayparts = {r[0] for r in con.execute(
        "select distinct daypart from marts.fct_spend_by_time_of_day").fetchall()}  # fmt: skip
    assert dayparts == {"morning", "afternoon", "evening", "late_night", "unknown"}
