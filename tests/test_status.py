"""The pipeline-monitor status file: what goes in it, and that nothing else does."""

import json
import os
import re
import stat
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest
from dagster import AssetSelection, DagsterInstance, build_run_status_sensor_context, materialize

from amex_pipeline.errors import EXIT_CHECKS_FAILED, EXIT_EXTERNAL, EXIT_USER_ERROR
from amex_pipeline.orchestration import status
from amex_pipeline.orchestration.dbt import amex_dbt
from amex_pipeline.orchestration.definitions import ALL_ASSETS, defs
from amex_pipeline.orchestration.resources import AmexData
from amex_pipeline.orchestration.status import (
    MAX_RUNS,
    RunFacts,
    auth_state,
    build_status,
    dbt_summary,
    record_run,
    run_entry,
    write_status,
)

NOW = datetime(2026, 1, 10, 18, 5, tzinfo=UTC)
T0 = NOW.timestamp() - 300
FETCHED = {"fetched": True, "pages": 1, "added": 3, "modified": 1, "removed": 0}
ISO_RE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?\+00:00$")


def facts(**overrides) -> RunFacts:
    base = dict(started=T0, finished=T0 + 120, status="success", tags={}, fetch_counts=FETCHED)
    return RunFacts(**(base | overrides))


def assert_contract_shaped(doc: dict) -> None:
    """The same rules pipeline-monitor enforces, written out: only known keys, identifiers,
    counts and UTC timestamps."""
    assert set(doc) == {
        "schema_version",
        "pipeline",
        "updated_at",
        "expected_interval_hours",
        "auth",
        "runs",
    }
    assert doc["pipeline"] == "amex" and ISO_RE.match(doc["updated_at"])
    assert len(doc["runs"]) <= MAX_RUNS
    for run in doc["runs"]:
        assert set(run) == status.RUN_KEYS
        assert ISO_RE.match(run["started_at"]) and ISO_RE.match(run["finished_at"])
        for key in ("failed_step", "error_type"):
            assert run[key] is None or status.IDENT_RE.fullmatch(run[key])
        assert run["rows_synced"] is None or isinstance(run["rows_synced"], int)
        if run["dbt"] is not None:
            assert set(run["dbt"]) == {"pass", "warn", "error", "skip", "failed_tests"}
            assert all(status.IDENT_RE.fullmatch(t) for t in run["dbt"]["failed_tests"])


# --- one run -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "tags, expected",
    [
        ({"dagster/schedule_name": "amex_daily_schedule"}, "schedule"),
        ({"dagster/parent_run_id": "abc"}, "retry"),
        ({}, "manual"),
    ],
)
def test_trigger(tags, expected):
    assert run_entry(facts(tags=tags), None)["trigger"] == expected


def test_success_entry():
    entry = run_entry(facts(), None)
    assert entry["status"] == "success" and entry["rows_synced"] == 4
    assert entry["failed_step"] is None and entry["error_type"] is None


def test_sample_run_has_no_row_count():
    assert (
        run_entry(facts(fetch_counts={"fetched": False, "files": 3}), None)["rows_synced"] is None
    )


@pytest.mark.parametrize(
    "exit_code, error_type",
    [
        (EXIT_CHECKS_FAILED, "ChecksFailedError"),
        (EXIT_USER_ERROR, "UserInputError"),
        (EXIT_EXTERNAL, "ExternalServiceError"),
        (None, "UnexpectedError"),
    ],
)
def test_failure_entry(exit_code, error_type):
    entry = run_entry(
        facts(status="failure", failed_step="amex_dbt", exit_code=exit_code, fetch_counts=None),
        None,
    )
    assert (entry["failed_step"], entry["error_type"]) == ("amex_dbt", error_type)


def test_odd_step_names_are_dropped():
    entry = run_entry(facts(status="failure", failed_step="has spaces; and more"), None)
    assert entry["failed_step"] is None


# --- auth --------------------------------------------------------------------------------


def test_successful_fetch_means_auth_ok():
    auth = auth_state(facts(), None)
    assert auth["ok"] is True and auth["error_code"] is None


def test_relink_error_means_auth_failing():
    f = facts(
        status="failure",
        failed_step="plaid_sync_pages",
        exit_code=EXIT_USER_ERROR,
        plaid_error_code="ITEM_LOGIN_REQUIRED",
        fetch_counts=None,
    )
    assert auth_state(f, None) == {
        "ok": False,
        "checked_at": datetime.fromtimestamp(T0 + 120, UTC).isoformat(),
        "error_code": "ITEM_LOGIN_REQUIRED",
    }


def test_other_failures_keep_the_last_auth_state():
    previous = {"ok": True, "checked_at": "2026-01-09T18:00:00+00:00", "error_code": None}
    rate_limited = facts(
        status="failure",
        failed_step="plaid_sync_pages",
        plaid_error_code="RATE_LIMIT_EXCEEDED",
        fetch_counts=None,
    )
    dbt_failed = facts(status="failure", failed_step="amex_dbt", fetch_counts=None)
    assert auth_state(rate_limited, previous) is previous
    assert auth_state(dbt_failed, previous) is previous


# --- dbt counts --------------------------------------------------------------------------


def _run_results(path: Path, results: list[dict], mtime: float) -> Path:
    path.write_text(json.dumps({"results": results}))
    os.utime(path, (mtime, mtime))
    return path


RESULTS = [
    {"unique_id": "model.amex_pipeline.stg_x", "status": "success"},
    {"unique_id": "test.amex_pipeline.not_null_stg_x_id.abc", "status": "pass"},
    {"unique_id": "test.amex_pipeline.uncategorized_share.def", "status": "warn", "failures": 3},
    {"unique_id": "test.amex_pipeline.unique_fct_y_day.123", "status": "fail", "failures": 1},
]


def test_dbt_counts_for_this_run(tmp_path):
    path = _run_results(tmp_path / "run_results.json", RESULTS, T0 + 60)
    summary = dbt_summary(path, T0, T0 + 120)
    assert (summary["pass"], summary["warn"], summary["error"]) == (2, 1, 1)
    assert summary["failed_tests"] == ["uncategorized_share", "unique_fct_y_day"]


def test_dbt_results_from_an_earlier_run_are_ignored(tmp_path):
    path = _run_results(tmp_path / "run_results.json", RESULTS, T0 - 86400)
    assert dbt_summary(path, T0, T0 + 120) is None


def test_missing_or_broken_run_results(tmp_path):
    assert dbt_summary(tmp_path / "none.json", T0, T0 + 120) is None
    broken = tmp_path / "broken.json"
    broken.write_text("{")
    os.utime(broken, (T0 + 1, T0 + 1))
    assert dbt_summary(broken, T0, T0 + 120) is None


# --- the file ----------------------------------------------------------------------------


def test_build_status_is_contract_shaped():
    doc = build_status(facts(), None, {}, NOW)
    assert_contract_shaped(doc)
    assert doc["auth"]["ok"] is True


def test_merge_keeps_newest_first_and_caps_history():
    previous = {}
    for day in range(MAX_RUNS + 5):
        start = T0 - day * 86400
        previous = build_status(facts(started=start, finished=start + 60), None, previous, NOW)
    starts = [r["started_at"] for r in previous["runs"]]
    assert len(starts) == MAX_RUNS
    assert starts == sorted(starts, reverse=True)
    assert starts[0] == datetime.fromtimestamp(T0, UTC).isoformat()


def test_same_run_twice_is_not_duplicated():
    doc = build_status(facts(), None, {}, NOW)
    assert len(build_status(facts(), None, doc, NOW)["runs"]) == 1


def test_malformed_previous_file_is_dropped_not_copied():
    previous = {
        "runs": [{"started_at": "x", "merchant": "SOMEWHERE"}, "junk"],
        "auth": {"ok": True, "token": "abc"},
    }
    doc = build_status(facts(fetch_counts=None), None, previous, NOW)
    assert len(doc["runs"]) == 1 and doc["auth"] is None
    assert "SOMEWHERE" not in json.dumps(doc)


def test_write_status_is_atomic_and_group_readable(tmp_path):
    os.umask(0o077)
    try:
        path = write_status(tmp_path, build_status(facts(), None, {}, NOW))
    finally:
        os.umask(0o022)
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert not (tmp_path / "status.json.tmp").exists()
    assert_contract_shaped(json.loads(path.read_text()))


def test_write_status_refuses_a_planted_symlink(tmp_path):
    target = tmp_path / "elsewhere"
    target.write_text("keep")
    (tmp_path / "status.json.tmp").symlink_to(target)
    with pytest.raises(OSError):
        write_status(tmp_path, build_status(facts(), None, {}, NOW))
    assert target.read_text() == "keep"


# --- end to end through Dagster ----------------------------------------------------------


def _context(instance, result, event):
    run = instance.get_run_by_id(result.run_id)
    return build_run_status_sensor_context(
        sensor_name="test", dagster_event=event, dagster_instance=instance, dagster_run=run
    )


def test_sensors_are_registered_and_on_by_default():
    names = {s.name for s in defs.sensors}
    assert names == {
        "pipeline_status_on_success",
        "pipeline_status_on_failure",
        "pipeline_status_on_canceled",
    }
    for sensor in defs.sensors:
        assert sensor.default_status.value == "RUNNING"
        assert sensor.minimum_interval_seconds >= 60


def test_record_run_after_a_real_sample_run(tmp_path, monkeypatch):
    out = tmp_path / "status"
    out.mkdir()
    monkeypatch.setenv(status.STATUS_DIR_ENV, str(out))
    db = tmp_path / "db" / "sample.duckdb"
    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS, instance=instance, resources={"amex": AmexData(db_path=str(db))}
    )
    assert result.success
    from amex_pipeline import dbt_runner

    run_results = dbt_runner.artifacts_dir(db) / "target" / "run_results.json"
    record_run(_context(instance, result, result.get_run_success_event()), "success", run_results)

    doc = json.loads((out / "status.json").read_text())
    assert_contract_shaped(doc)
    [run] = doc["runs"]
    assert run["status"] == "success" and run["trigger"] == "manual"
    assert run["rows_synced"] is None  # sample data: nothing fetched
    assert run["dbt"]["pass"] > 0 and run["dbt"]["error"] == 0
    assert doc["auth"] is None  # sample data never talks to Plaid


def test_record_run_after_a_failed_run(tmp_path, monkeypatch):
    out = tmp_path / "status"
    out.mkdir()
    monkeypatch.setenv(status.STATUS_DIR_ENV, str(out))
    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(amex_dbt),
        instance=instance,
        resources={"amex": AmexData(db_path=str(tmp_path / "empty.duckdb"))},
        raise_on_error=False,
    )
    assert not result.success
    failure = result.get_run_failure_event()
    record_run(_context(instance, result, failure), "failure", tmp_path / "none.json")

    [run] = json.loads((out / "status.json").read_text())["runs"]
    assert run["status"] == "failure"
    assert run["failed_step"] == "amex_dbt" and run["error_type"] == "UserInputError"
    assert run["dbt"] is None


def test_nothing_written_without_the_setting(tmp_path, monkeypatch):
    monkeypatch.delenv(status.STATUS_DIR_ENV, raising=False)
    record_run(object(), "success")  # returns before touching the context
    assert not list(tmp_path.iterdir())


def test_a_broken_status_folder_never_breaks_the_pipeline(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv(status.STATUS_DIR_ENV, str(tmp_path / "missing"))
    record_run(object(), "success")  # bad context and missing folder: logged, not raised
    assert "couldn't write the pipeline-monitor status file" in caplog.text


# --- optional: the real validator, when pipeline-monitor sits next to this repo ----------

MONITOR_SRC = Path(__file__).resolve().parents[2] / "pipeline-monitor" / "src"


@pytest.mark.skipif(not MONITOR_SRC.exists(), reason="pipeline-monitor isn't checked out here")
def test_pipeline_monitor_accepts_the_file(monkeypatch):
    monkeypatch.syspath_prepend(str(MONITOR_SRC))
    from pipeline_monitor.contract import parse_status

    previous = {}
    for i, f in enumerate(
        [
            facts(started=T0 - 2 * 86400, finished=T0 - 2 * 86400 + 90),
            facts(
                started=T0 - 86400,
                finished=T0 - 86400 + 30,
                status="failure",
                failed_step="plaid_sync_pages",
                exit_code=EXIT_USER_ERROR,
                plaid_error_code="ITEM_LOGIN_REQUIRED",
                fetch_counts=None,
            ),
            facts(),
        ]
    ):
        dbt = {
            "pass": 47,
            "warn": i,
            "error": 0,
            "skip": 0,
            "failed_tests": ["uncategorized_share"],
        }
        previous = build_status(f, dbt, previous, NOW)
    parsed = parse_status(json.loads(json.dumps(previous)), expected_name="amex")
    assert len(parsed.runs) == 3 and parsed.auth.ok
    sys.modules.pop("pipeline_monitor.contract", None)
