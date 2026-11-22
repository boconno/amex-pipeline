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
