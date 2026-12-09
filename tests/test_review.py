"""category-stats is paste-safe; review-merchants shows names but never logs them."""

import re
import shutil

import duckdb
import pytest

from amex_pipeline.cli import load_into
from amex_pipeline.dbt_runner import run_dbt
from amex_pipeline.logs import log_file, setup_logging
from amex_pipeline.review import category_stats, review_merchants

MERCHANTS = ["Starbucks", "Uber", "Amazon", "Corner Tap", "Pizza", "SUNOCO", "SUSHI", "ACME"]


@pytest.fixture(scope="module")
def built_db(tmp_path_factory):
    db = tmp_path_factory.mktemp("db") / "sample.duckdb"
    load_into(db, "sample")
    run_dbt(db, ["build"], verbose=False, load_hint="")
    con = duckdb.connect(str(db))
    con.execute("checkpoint")
    con.close()
    return db


@pytest.fixture
def db(built_db, tmp_path):
    copy = tmp_path / "copy.duckdb"  # dbt keeps its own connection to built_db open
    shutil.copy(built_db, copy)
    return copy


def test_category_stats_has_counts_and_codes_only(db, capsys):
    setup_logging()
    category_stats(db)
    out = capsys.readouterr()
    text = out.out + out.err + log_file().read_text()
    assert "posted purchases:" in text and "plaid_detailed" in text
    assert "GENERAL_SERVICES_OTHER_GENERAL_SERVICES" in text
    for name in MERCHANTS:
        assert name.lower() not in text.lower(), name
    assert not re.search(r"\$|\d+\.\d\d\b", text)  # no amounts
    assert not re.search(r"\d{4}-\d{2}-\d{2}", out.out + out.err)  # no dates (logs stamp time)


def test_category_stats_hides_unexpected_codes(db, capsys):
    con = duckdb.connect(str(db))
    con.execute("update marts.fct_transactions set pfc_detailed = 'LEAK<b>4242', "
                "category_source = 'none' where rowid < 3")  # fmt: skip
    con.close()
    setup_logging()
    category_stats(db)
    text = capsys.readouterr().out + log_file().read_text()
    assert "4242" not in text and "(unrecognized)" in text


def test_review_merchants_prints_names_but_never_logs_them(db, capsys):
    setup_logging()
    review_merchants(db, limit=10)
    printed = capsys.readouterr().out
    assert printed.startswith("PRIVATE") and "Starbucks" in printed
    logged = log_file().read_text() if log_file().exists() else ""
    for name in MERCHANTS:
        assert name not in logged
