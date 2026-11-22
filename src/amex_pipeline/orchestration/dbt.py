"""The dbt models as Dagster assets, and their tests as asset checks.

dagster-dbt supplies the asset and check definitions (from dbt's manifest). dbt itself
runs through the CLI's quiet runner, not dagster-dbt's: that one copies all of dbt's
output, including error text that can quote data, into Dagster's logs. Results are read
back from run_results.json: statuses and failing-row counts only.
"""

import fcntl
import json
import os
from collections.abc import Iterator

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    MaterializeResult,
)
from dagster_dbt import DagsterDbtTranslator, dbt_assets
from dagster_dbt.asset_utils import DAGSTER_DBT_UNIQUE_ID_METADATA_KEY as UNIQUE_ID
from dagster_dbt.asset_utils import get_subset_selection_for_context

from amex_pipeline import config, dbt_runner
from amex_pipeline.errors import ChecksFailedError
from amex_pipeline.orchestration.assets import safe_errors
from amex_pipeline.orchestration.resources import AmexData

MANIFEST_DIR = config.DBT_DIR / "target" / "dagster"  # git-ignored; holds no data
INDIRECT_SELECTION_ENV = "DBT_INDIRECT_SELECTION"


class AmexTranslator(DagsterDbtTranslator):
    def get_group_name(self, dbt_resource_props) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        if dbt_resource_props.get("resource_type") == "model" and len(fqn) > 2:
            return fqn[1]  # staging, intermediate or marts
        return super().get_group_name(dbt_resource_props)


def _parse_manifest() -> dict:
    """Parse the dbt project. A lock makes processes that load these definitions at the
    same time (the daemon, the web UI, each run) take turns on the shared folder."""
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    with open(MANIFEST_DIR / "parse.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return json.loads(dbt_runner.parse_project(MANIFEST_DIR).read_text())


TRANSLATOR = AmexTranslator()
MANIFEST = _parse_manifest()


def _check_result(check_key, result: dict) -> AssetCheckResult:
    status = str(result["status"]).lower()
    metadata = {"failing_rows": result.get("failures") or 0}
    if status == "error":
        metadata = {"could_not_run": True}  # dbt's message can quote data; see its local log
    return AssetCheckResult(
        asset_key=check_key.asset_key,
        check_name=check_key.name,
        passed=status == "pass",
        severity=AssetCheckSeverity.WARN if status == "warn" else AssetCheckSeverity.ERROR,
        metadata=metadata,
    )


def _events(context: AssetExecutionContext, amex: AmexData):
    selection, indirect = get_subset_selection_for_context(
        context=context,
        manifest=MANIFEST,
        select="fqn:*",
        exclude=None,
        selector=None,
        dagster_dbt_translator=TRANSLATOR,
        current_dbt_indirect_selection_env=os.environ.get(INDIRECT_SELECTION_ENV),
    )
    if indirect is not None:
        os.environ[INDIRECT_SELECTION_ENV] = indirect
    db_path = amex.database()
    load_hint = "materialize the raw tables first"
    failed = None
    try:
        dbt_runner.run_dbt(db_path, ["build", *selection], verbose=False, load_hint=load_hint)
    except ChecksFailedError as err:
        failed = err  # report what did run first
    finally:
        os.environ.pop(INDIRECT_SELECTION_ENV, None)

    assets = {s.metadata[UNIQUE_ID]: s.key for s in context.assets_def.specs}
    checks = {s.metadata[UNIQUE_ID]: s.key for s in context.assets_def.check_specs}
    run_results = dbt_runner.artifacts_dir(db_path) / "target" / "run_results.json"
    for result in json.loads(run_results.read_text())["results"]:
        unique_id, status = result["unique_id"], str(result["status"]).lower()
        key, check_key = assets.get(unique_id), checks.get(unique_id)
        if key in context.selected_asset_keys and status == "success":
            yield MaterializeResult(
                asset_key=key, metadata={"seconds": round(result.get("execution_time") or 0, 2)}
            )
        elif check_key in context.selected_asset_check_keys and status != "skipped":
            yield _check_result(check_key, result)
    if failed:
        # Also names failures that aren't asset checks (tests on sources, models that
        # could not run): the same paste-safe lines the CLI prints.
        lines, _ = dbt_runner.summarize(run_results)
        raise ChecksFailedError("\n".join([failed.message, *lines]))


@dbt_assets(manifest=MANIFEST, dagster_dbt_translator=TRANSLATOR)
def amex_dbt(context: AssetExecutionContext, amex: AmexData) -> Iterator:
    """Runs `dbt build` on the selected models: builds them and runs their tests."""
    with safe_errors():
        yield from _events(context, amex)
