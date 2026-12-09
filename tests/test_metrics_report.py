"""The HTML metrics report: built from the sample marts, self-contained, escaped, private."""

import os
import re
import shutil
import stat

import duckdb
import pytest

from amex_pipeline.cli import load_into
from amex_pipeline.dbt_runner import run_dbt
from amex_pipeline.errors import UserInputError
from amex_pipeline.metrics_report import write_report

MARKER = "<script>alert('LEAKCHECK4242')</script>"


@pytest.fixture(scope="module")
def built_db(tmp_path_factory):
    db = tmp_path_factory.mktemp("db") / "sample.duckdb"
    load_into(db, "sample")
    run_dbt(db, ["build"], verbose=False, load_hint="")
    return db


def test_report_is_private_self_contained_and_escaped(built_db, tmp_path, caplog):
    # A hostile canonical merchant name must be escaped, never run. Work on a copy: dbt
    # keeps its own connection to built_db open in this process.
    con = duckdb.connect(str(built_db))
    con.execute("checkpoint")
    con.close()
    db = tmp_path / "copy.duckdb"
    shutil.copy(built_db, db)
    con = duckdb.connect(str(db))
    con.execute("update marts.fct_daily_spend_by_merchant set canonical_merchant = ? "
                "where canonical_merchant = 'DoorDash'", [MARKER])  # fmt: skip
    con.close()

    out = tmp_path / "reports" / "spend-metrics.html"
    with caplog.at_level("INFO"):
        write_report(db, out)
    page = out.read_text()

    assert stat.S_IMODE(os.stat(out).st_mode) == 0o600
    assert MARKER not in page and "&lt;script&gt;alert(" in page
    assert "default-src 'none'" in page  # CSP: the page can't fetch anything
    assert not re.search(r"""(src|href)=["']?(https?:)?//""", page)  # no external resources
    for heading in ("Spend per week", "Spend per month", "Average weekly spend by category",
                    "When you spend", "How purchases were categorized"):  # fmt: skip
        assert heading in page
    # Logs carry the path only: no amounts.
    assert not re.search(r"\$\d", caplog.text)


def test_report_needs_built_marts(tmp_path):
    db = tmp_path / "empty.duckdb"
    duckdb.connect(str(db)).close()
    with pytest.raises(UserInputError, match="metric marts are missing"):
        write_report(db, tmp_path / "out.html")
