"""The daily job: fetch -> load -> dbt.

13:00 America/New_York, well away from whoop-pipeline's 09:00 run on the shared Pi.
Plaid refreshes transactions several times a day, so the exact time matters little.

The schedule starts switched off; turn it on under Automation in the UI. A failed step
is retried once, RETRY_DELAY_S later, unless a retry can't help (see `safe_errors`).
"""

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    RetryPolicy,
    ScheduleDefinition,
    define_asset_job,
)

DAILY_CRON = "0 13 * * *"
TIMEZONE = "America/New_York"  # stated, so the run time never shifts with the machine
RETRY_DELAY_S = 600

daily_job = define_asset_job(
    "amex_daily",
    selection=AssetSelection.all(),
    description="Sync new transactions from Plaid, reload the raw tables and run dbt build.",
    op_retry_policy=RetryPolicy(max_retries=1, delay=RETRY_DELAY_S),
)

daily_schedule = ScheduleDefinition(
    job=daily_job,
    cron_schedule=DAILY_CRON,
    execution_timezone=TIMEZONE,
    default_status=DefaultScheduleStatus.STOPPED,
)
