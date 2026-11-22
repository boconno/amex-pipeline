import pytest
from dagster import AssetKey, AssetSelection, materialize

from amex_pipeline.orchestration import schedule
from amex_pipeline.orchestration.dbt import amex_dbt
from amex_pipeline.orchestration.definitions import ALL_ASSETS, defs
from amex_pipeline.orchestration.resources import AmexData


@pytest.fixture(scope="module")
def built_sample(tmp_path_factory):
    """Every asset materialized once on sample data, into a throwaway database."""
    db = tmp_path_factory.mktemp("dagster") / "sample.duckdb"
    return materialize(ALL_ASSETS, resources={"amex": AmexData(db_path=str(db))})


def test_lineage_runs_from_fetch_to_contract_marts():
    graph = defs.resolve_asset_graph()
    events = AssetKey(["plaid", "plaid_transaction_events"])
    assert graph.get(events).parent_keys == {AssetKey("plaid_sync_pages")}
    # The raw tables are the same assets as the dbt sources, so the graph connects.
    stg = graph.get(AssetKey(["staging", "stg_plaid__transaction_events"]))
    assert events in stg.parent_keys
    rules = graph.get(AssetKey(["staging", "stg_labels__category_rules"]))
    assert AssetKey(["labels", "category_rules"]) in rules.parent_keys
    assert AssetKey(["marts", "fct_daily_spend_by_category"]) in graph.get_all_asset_keys()


def test_materialize_everything_on_sample_data(built_sample):
    assert built_sample.success
    keys = {e.asset_key.to_user_string() for e in built_sample.get_asset_materialization_events()}
    assert {"plaid_sync_pages", "marts/fct_daily_spend_by_category"} <= keys
    assert "category_rules_file" not in keys  # external: you maintain the file
    checks = built_sample.get_asset_check_evaluations()
    assert checks and all(c.passed for c in checks)


def test_sample_run_never_fetches(built_sample):
    [fetch] = [
        e
        for e in built_sample.get_asset_materialization_events()
        if e.asset_key == AssetKey("plaid_sync_pages")
    ]
    assert fetch.materialization.metadata["fetched"].value is False


def test_dbt_fails_with_a_hint_when_raw_tables_are_missing(tmp_path):
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(amex_dbt),
        resources={"amex": AmexData(db_path=str(tmp_path / "empty.duckdb"))},
        raise_on_error=False,
    )
    assert not result.success
    [failure] = [e for e in result.all_events if e.is_step_failure]
    assert "no database at" in failure.step_failure_data.error.message


def test_schedule_stays_clear_of_the_whoop_run():
    hour = int(schedule.DAILY_CRON.split()[1])
    assert schedule.TIMEZONE == "America/New_York" and abs(hour - 9) >= 2
