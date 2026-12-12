"""Everything Dagster loads: `dagster dev --module-name amex_pipeline.orchestration.definitions`.

Steps run one at a time in a single process (in_process_executor): they share one
DuckDB file, which allows only one writer.
The data source is $AMEX_SOURCE (default sample), read once when Dagster starts.
"""

from dagster import Definitions, in_process_executor

from amex_pipeline import config
from amex_pipeline.orchestration.assets import RULES_FILE, plaid_sync_pages, raw_tables
from amex_pipeline.orchestration.dbt import amex_dbt
from amex_pipeline.orchestration.export import platform_export
from amex_pipeline.orchestration.resources import AmexData
from amex_pipeline.orchestration.schedule import daily_job, daily_schedule
from amex_pipeline.orchestration.status import STATUS_SENSORS
from amex_pipeline.orchestration.summary import pipeline_monitor_summary

ALL_ASSETS = [
    RULES_FILE,
    plaid_sync_pages,
    raw_tables,
    amex_dbt,
    pipeline_monitor_summary,
    platform_export,
]

defs = Definitions(
    assets=ALL_ASSETS,
    jobs=[daily_job],
    schedules=[daily_schedule],
    sensors=STATUS_SENSORS,
    resources={"amex": AmexData(source=config.current_source())},
    executor=in_process_executor,
)
