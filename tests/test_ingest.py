import json

import duckdb
import pytest

from amex_pipeline import config
from amex_pipeline.errors import UserInputError
from amex_pipeline.ingest.plaid_sync import load_sync_pages
from amex_pipeline.ingest.rules import load_rules

SECRET_VALUE = "MERCHANTLEAK77"


def test_load_sample_sync_pages():
    conn = duckdb.connect()
    counts = load_sync_pages(conn, config.SYNC_DIRS["sample"])
    assert counts["raw.plaid_transaction_events"] > 100
    rows = conn.execute("select change_type from raw.plaid_transaction_events").fetchall()
    kinds = {r[0] for r in rows}
    assert kinds == {"added", "modified", "removed"}


def test_missing_sync_dir_is_a_user_error(tmp_path):
    with pytest.raises(UserInputError, match="no saved sync pages"):
        load_sync_pages(duckdb.connect(), tmp_path)


def test_bad_page_error_names_the_file_not_its_contents(tmp_path):
    (tmp_path / "2026-01-01T000000Z-001.json").write_text(
        json.dumps({"added": [{"name": SECRET_VALUE}], "modified": [], "removed": []})
    )
    with pytest.raises(UserInputError) as err:
        load_sync_pages(duckdb.connect(), tmp_path)
    assert "no transaction_id" in err.value.message
    assert SECRET_VALUE not in err.value.message


def _rules(tmp_path, body):
    path = tmp_path / "rules.csv"
    path.write_text("priority,match_field,pattern,category,canonical_merchant\n" + body)
    return path


def test_load_sample_rules():
    assert load_rules(duckdb.connect(), config.RULES_FILES["sample"])["raw.category_rules"] > 0


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (f"x,merchant_name,{SECRET_VALUE},groceries,A", "priority is not a whole number"),
        (f"1,somewhere,{SECRET_VALUE},groceries,A", "match_field must be one of"),
        ("1,merchant_name,ab,groceries,A", "shorter than 3 characters"),
        (f"1,merchant_name,{SECRET_VALUE},,A", "category is empty"),
    ],
)
def test_rule_errors_name_row_and_column_only(tmp_path, row, expected):
    with pytest.raises(UserInputError) as err:
        load_rules(duckdb.connect(), _rules(tmp_path, row + "\n"))
    assert expected in err.value.message and "row 2" in err.value.message
    assert SECRET_VALUE not in err.value.message
