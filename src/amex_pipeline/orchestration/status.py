"""Write a values-free status file for pipeline-monitor after every daily run.

The format is pipeline-monitor's status contract (its docs/status-contract.md): names,
counts, times and statuses only. pipeline-monitor rejects anything else, so this module
builds each field from codes and counts and drops anything that isn't an identifier.

Run-status sensors call `record_run` when a daily run succeeds, fails or is canceled.
It merges that run into the last 30 kept in the file and writes it atomically. Nothing
is written unless AMEX_STATUS_DIR is set (it is on the Pi: /var/lib/pipeline-status/amex).
"""

from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import (
    DagsterEventType,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunStatusSensorContext,
    run_status_sensor,
)

from amex_pipeline import config, dbt_runner
from amex_pipeline.errors import (
    EXIT_BUG,
    EXIT_CHECKS_FAILED,
    EXIT_EXTERNAL,
    EXIT_USER_ERROR,
)
from amex_pipeline.orchestration.resources import AmexData
from amex_pipeline.orchestration.schedule import daily_job
from amex_pipeline.plaid_api.client import USER_ERRORS

log = logging.getLogger(__name__)

STATUS_DIR_ENV = "AMEX_STATUS_DIR"
PIPELINE = "amex"
SCHEMA_VERSION = 1
EXPECTED_INTERVAL_HOURS = 24
MAX_RUNS = 30
MAX_FAILED_TESTS = 50
FETCH_STEP = "plaid_sync_pages"
SENSOR_INTERVAL_S = 120

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.:/\-]{0,127}$")
ERROR_TYPES = {
    EXIT_CHECKS_FAILED: "ChecksFailedError",
    EXIT_USER_ERROR: "UserInputError",
    EXIT_EXTERNAL: "ExternalServiceError",
    EXIT_BUG: "UnexpectedError",
}
RUN_KEYS = {
    "started_at",
    "finished_at",
    "status",
    "trigger",
    "failed_step",
    "error_type",
    "rows_synced",
    "dbt",
}


def ident(value: object) -> str | None:
    """The value if it's a plain identifier, else None: nothing else may go in the file."""
    text = str(value) if value is not None else ""
    return text if IDENT_RE.fullmatch(text) else None


def iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=UTC).isoformat()


# --- what happened in one run ------------------------------------------------------------


@dataclass(frozen=True)
class RunFacts:
    """Everything the status file needs about a run, gathered from Dagster's records."""

    started: float
    finished: float
    status: str  # success, failure or canceled
    tags: dict[str, str]
    failed_step: str | None = None
    exit_code: int | None = None
    plaid_error_code: str | None = None
    fetch_counts: dict[str, Any] | None = None  # plaid_sync_pages' materialization metadata


def trigger(tags: dict[str, str]) -> str:
    if tags.get("dagster/parent_run_id"):
        return "retry"
    if tags.get("dagster/schedule_name"):
        return "schedule"
    return "manual"


def rows_synced(fetch_counts: dict[str, Any] | None) -> int | None:
    if not fetch_counts or not fetch_counts.get("fetched"):
        return None
    total = 0
    for key in ("added", "modified", "removed"):
        value = fetch_counts.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        total += value
    return total


def dbt_summary(run_results: Path, started: float, finished: float) -> dict[str, Any] | None:
    """dbt counts for this run, if dbt ran during it: the same counts the CLI prints."""
    try:
        modified = run_results.stat().st_mtime
    except OSError:
        return None
    if not started - 1 <= modified <= finished + 1:
        return None  # left over from an earlier run: dbt didn't run this time
    try:
        lines, counts = dbt_runner.summarize(run_results)
        results = json.loads(run_results.read_text())["results"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    failed = []
    for result in results:
        status = str(result.get("status", "")).lower()
        unique_id = str(result.get("unique_id", ""))
        if unique_id.startswith("test.") and status in ("warn", "fail", "error"):
            name = ident(unique_id.split(".")[2] if unique_id.count(".") >= 2 else None)
            if name and name not in failed:
                failed.append(name)
    return {
        "pass": counts["PASS"],
        "warn": counts["WARN"],
        "error": counts["ERROR"],
        "skip": counts["SKIP"],
        "failed_tests": failed[:MAX_FAILED_TESTS],
    }


def run_entry(facts: RunFacts, dbt: dict[str, Any] | None) -> dict[str, Any]:
    failed = facts.status == "failure"
    return {
        "started_at": iso(facts.started),
        "finished_at": iso(max(facts.finished, facts.started)),
        "status": facts.status,
        "trigger": trigger(facts.tags),
        "failed_step": ident(facts.failed_step) if failed else None,
        "error_type": ERROR_TYPES.get(facts.exit_code, "UnexpectedError") if failed else None,
        "rows_synced": rows_synced(facts.fetch_counts),
        "dbt": dbt,
    }


def auth_state(facts: RunFacts, previous: dict | None) -> dict | None:
    """A successful fetch proves the connection works; a Plaid error you must fix proves it
    doesn't. Anything else leaves the last known state alone."""
    when = iso(facts.finished)
    if rows_synced(facts.fetch_counts) is not None:
        return {"ok": True, "checked_at": when, "error_code": None}
    if facts.failed_step == FETCH_STEP and facts.plaid_error_code in USER_ERRORS:
        return {"ok": False, "checked_at": when, "error_code": facts.plaid_error_code}
    return previous


# --- the file ----------------------------------------------------------------------------


def _previous_runs(doc: dict) -> list[dict]:
    """Runs this module wrote before. Anything malformed is dropped rather than repaired."""
    runs = doc.get("runs")
    if not isinstance(runs, list):
        return []
    kept = []
    for run in runs:
        if isinstance(run, dict) and set(run) == RUN_KEYS and isinstance(run["started_at"], str):
            kept.append(run)
    return kept


def _previous_auth(doc: dict) -> dict | None:
    auth = doc.get("auth")
    if isinstance(auth, dict) and set(auth) == {"ok", "checked_at", "error_code"}:
        return auth
    return None


def read_status(path: Path) -> dict:
    try:
        doc = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


def build_status(facts: RunFacts, dbt: dict | None, previous: dict, now: datetime) -> dict:
    entry = run_entry(facts, dbt)
    runs = [r for r in _previous_runs(previous) if r["started_at"] != entry["started_at"]]
    runs.append(entry)
    runs.sort(key=lambda r: datetime.fromisoformat(r["started_at"]), reverse=True)
    return {
        "schema_version": SCHEMA_VERSION,
        "pipeline": PIPELINE,
        "updated_at": now.isoformat(),
        "expected_interval_hours": EXPECTED_INTERVAL_HOURS,
        "auth": auth_state(facts, _previous_auth(previous)),
        "runs": runs[:MAX_RUNS],
    }


def write_status(directory: Path, doc: dict) -> Path:
    """Atomic write, mode 0640 (the folder's setgid group lets pipeline-monitor read it)."""
    path = directory / "status.json"
    tmp = directory / "status.json.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o640)
    try:
        os.fchmod(fd, 0o640)  # the services run with UMask=0077
        with os.fdopen(fd, "w", closefd=False) as handle:
            json.dump(doc, handle, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
    finally:
        os.close(fd)
    os.replace(tmp, path)
    return path


def status_dir() -> Path | None:
    value = os.environ.get(STATUS_DIR_ENV)
    return Path(value) if value else None


# --- from Dagster ------------------------------------------------------------------------


def _metadata_value(entry) -> Any:
    return getattr(entry, "value", entry)


def gather_facts(context: RunStatusSensorContext, status: str) -> RunFacts:
    run = context.dagster_run
    instance = context.instance
    record = instance.get_run_record_by_id(run.run_id)
    started = (record.start_time or record.create_timestamp.timestamp()) if record else 0.0
    finished = (record.end_time or record.update_timestamp.timestamp()) if record else started

    failed_step = exit_code = plaid_code = None
    for event in instance.get_records_for_run(
        run.run_id, of_type=DagsterEventType.STEP_FAILURE
    ).records:
        dagster_event = event.event_log_entry.dagster_event
        failed_step = dagster_event.step_key
        failure = dagster_event.event_specific_data
        user_data = getattr(failure, "user_failure_data", None)
        metadata = getattr(user_data, "metadata", None) or {}
        code = _metadata_value(metadata.get("exit_code"))
        exit_code = code if isinstance(code, int) else EXIT_BUG
        plaid_code = ident(_metadata_value(metadata.get("plaid_error_code")))

    fetch_counts = None
    for event in instance.get_records_for_run(
        run.run_id, of_type=DagsterEventType.ASSET_MATERIALIZATION
    ).records:
        materialization = event.event_log_entry.dagster_event.event_specific_data.materialization
        if materialization.asset_key.to_user_string() == FETCH_STEP:
            fetch_counts = {k: _metadata_value(v) for k, v in materialization.metadata.items()}

    return RunFacts(
        started=started,
        finished=finished,
        status=status,
        tags=dict(run.tags),
        failed_step=failed_step,
        exit_code=exit_code,
        plaid_error_code=plaid_code,
        fetch_counts=fetch_counts,
    )


def default_run_results() -> Path:
    db_path = AmexData(source=config.current_source()).database()
    return dbt_runner.artifacts_dir(db_path) / "target" / "run_results.json"


def record_run(
    context: RunStatusSensorContext, status: str, run_results: Path | None = None
) -> None:
    directory = status_dir()
    if directory is None:
        return
    try:
        facts = gather_facts(context, status)
        run_results = run_results or default_run_results()
        dbt = dbt_summary(run_results, facts.started, facts.finished)
        path = directory / "status.json"
        write_status(directory, build_status(facts, dbt, read_status(path), datetime.now(UTC)))
        log.info("wrote the pipeline-monitor status file (%s)", status)
    except Exception as err:  # noqa: BLE001 - a status file must never break the pipeline
        log.warning("couldn't write the pipeline-monitor status file (%s)", type(err).__name__)


def _sensor(run_status: DagsterRunStatus, status: str):
    @run_status_sensor(
        name=f"pipeline_status_on_{status}",
        run_status=run_status,
        monitored_jobs=[daily_job],
        default_status=DefaultSensorStatus.RUNNING,
        minimum_interval_seconds=SENSOR_INTERVAL_S,
        description=f"Writes pipeline-monitor's status file when a daily run ends ({status}).",
    )
    def sensor(context: RunStatusSensorContext):
        record_run(context, status)

    return sensor


STATUS_SENSORS = [
    _sensor(DagsterRunStatus.SUCCESS, "success"),
    _sensor(DagsterRunStatus.FAILURE, "failure"),
    _sensor(DagsterRunStatus.CANCELED, "canceled"),
]
