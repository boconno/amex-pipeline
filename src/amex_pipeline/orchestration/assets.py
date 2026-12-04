"""Assets for the saved sync pages and the raw tables, plus values-free error handling.

Asset metadata holds counts only. Errors are turned into a Dagster Failure whose text
is the same values-free message the CLI would print: Dagster would otherwise show the
full exception message and its causes, which can quote data (e.g. a database error).
"""

from collections.abc import Iterator
from contextlib import contextmanager

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    DagsterError,
    Failure,
    MaterializeResult,
    asset,
    multi_asset,
)

from amex_pipeline import config
from amex_pipeline.db import connect
from amex_pipeline.errors import (
    EXIT_CHECKS_FAILED,
    EXIT_USER_ERROR,
    PipelineError,
    safe_location,
)
from amex_pipeline.ingest import plaid_sync, rules
from amex_pipeline.orchestration.resources import AmexData

# Failures a retry can't fix: failed dbt checks, and things you need to fix yourself.
NO_RETRY_EXIT_CODES = {EXIT_CHECKS_FAILED, EXIT_USER_ERROR}


@contextmanager
def safe_errors() -> Iterator[None]:
    """Re-raise any error as a Failure with a values-free message and no chained causes."""
    try:
        yield
    except DagsterError:
        raise  # Dagster's own errors name assets and steps, never data
    except PipelineError as err:
        hint = f" (hint: {err.hint})" if err.hint else ""
        metadata = {"exit_code": err.exit_code}
        if code := getattr(err, "error_code", None):
            metadata["plaid_error_code"] = code  # a Plaid code like ITEM_LOGIN_REQUIRED
        raise Failure(
            err.message + hint,
            metadata=metadata,
            allow_retries=err.exit_code not in NO_RETRY_EXIT_CODES,
        ) from None
    except Exception as err:
        raise Failure(
            f"unexpected {type(err).__name__} at {safe_location(err)}: a bug in amex-pipeline, "
            "not a problem with your data. Run the same step with the CLI and --debug for details.",
        ) from None


def raw_key(table: str) -> AssetKey:
    """The key dagster-dbt gives the matching dbt source: [source name, table name]."""
    source = "labels" if table == rules.TABLE else "plaid"
    return AssetKey([source, table.split(".", 1)[1]])


RULES_FILE = AssetSpec(
    "category_rules_file",
    group_name="sources",
    description="Your merchant -> category rules. Real data: data/labels/category_rules.csv.",
)


@asset(
    key="plaid_sync_pages",
    group_name="sources",
    description="Saved /transactions/sync pages. Real data: fetches new changes from Plaid.",
)
def plaid_sync_pages(context: AssetExecutionContext, amex: AmexData) -> MaterializeResult:
    with safe_errors():
        if amex.checked_source() == "sample":
            files = plaid_sync.saved_files(amex.sync_dir())
            context.log.info("sample data: using the committed sync pages")
            return MaterializeResult(metadata={"fetched": False, "files": len(files)})
        # Imported here so sample runs never touch credentials or the network.
        from amex_pipeline.cli import plaid_client
        from amex_pipeline.plaid_api.client import make_http_client
        from amex_pipeline.plaid_api.sync import sync_transactions

        with make_http_client() as http:
            result = sync_transactions(plaid_client(http), amex.sync_dir(), config.STATE_DIR)
        return MaterializeResult(
            metadata={
                "fetched": True,
                "pages": result.pages,
                "added": result.added,
                "modified": result.modified,
                "removed": result.removed,
                "first_sync": result.first_sync,
            }
        )


@multi_asset(
    specs=[
        AssetSpec(raw_key(plaid_sync.TABLE), deps=[plaid_sync_pages], group_name="raw"),
        AssetSpec(raw_key(plaid_sync.ACCOUNTS_TABLE), deps=[plaid_sync_pages], group_name="raw"),
        AssetSpec(raw_key(rules.TABLE), deps=[RULES_FILE], group_name="raw"),
    ],
    description="Loads every saved sync page and your rules into the raw schema.",
)
def raw_tables(amex: AmexData) -> Iterator[MaterializeResult]:
    with safe_errors():
        with connect(amex.database()) as conn:
            counts = plaid_sync.load_sync_pages(conn, amex.sync_dir())
            counts |= rules.load_rules(conn, amex.rules_file())
        for table, rows in counts.items():
            yield MaterializeResult(asset_key=raw_key(table), metadata={"rows": rows})
