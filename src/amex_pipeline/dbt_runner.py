"""Run dbt against a DuckDB file and summarise the results without data values.

By default dbt's own console output is switched off and replaced by a summary built from
its run_results.json: test names, statuses and failing-row counts only. dbt's error
messages can quote data (e.g. a database error), so they go only to dbt's local log.

dbt's artifacts live next to the database they describe:
    <database folder>/dbt/<database name>/{target,logs}
so for real data they stay inside the git-ignored data/ folder.
"""

import json
import logging
import os
from pathlib import Path

import duckdb

from amex_pipeline import config
from amex_pipeline.db import connect
from amex_pipeline.errors import ChecksFailedError, ToolFailedError, UserInputError
from amex_pipeline.ingest import plaid_sync, rules

log = logging.getLogger(__name__)

# dbt commands that produce run_results.json and get the quiet summary treatment.
RUN_COMMANDS = {"build", "run", "test", "seed", "snapshot"}

REQUIRED_RAW_TABLES = [plaid_sync.TABLE, plaid_sync.ACCOUNTS_TABLE, rules.TABLE]

STATUS_LABELS = {
    "pass": "PASS",
    "success": "PASS",
    "warn": "WARN",
    "fail": "ERROR",
    "error": "ERROR",
    "runtime error": "ERROR",
    "skipped": "SKIP",
}


def artifacts_dir(db_path: Path) -> Path:
    return db_path.parent / "dbt" / db_path.stem


def check_raw_tables(db_path: Path, load_hint: str) -> None:
    """Fail early, with the command to fix it, if the database or raw tables are missing."""
    if not db_path.exists():
        raise UserInputError(f"no database at {config.show_path(db_path)}", hint=load_hint)
    # Not read-only: dbt-duckdb keeps its connection open within a process (e.g. a Dagster
    # run), and DuckDB refuses a second connection to that file with different settings.
    with connect(db_path) as conn:
        present = {
            f"{schema}.{name}"
            for schema, name in conn.execute(
                "SELECT table_schema, table_name FROM information_schema.tables"
            ).fetchall()
        }
    missing = [t for t in REQUIRED_RAW_TABLES if t not in present]
    if missing:
        raise UserInputError(
            f"{config.show_path(db_path)} is missing raw tables: {missing}", hint=load_hint
        )


def summarize(run_results_path: Path) -> tuple[list[str], dict[str, int]]:
    """Paste-safe lines for every non-passing node, plus counts per status."""
    results = json.loads(run_results_path.read_text())["results"]
    counts = {"PASS": 0, "WARN": 0, "ERROR": 0, "SKIP": 0}
    lines = []
    for result in results:
        label = STATUS_LABELS.get(str(result["status"]).lower(), "ERROR")
        counts[label] += 1
        resource, _, name = result["unique_id"].split(".")[:3]
        failures = result.get("failures")
        if label in ("WARN", "ERROR") and resource == "test" and result["status"] != "error":
            lines.append(f"  {label:<5} {failures or 0:>5}  {name}")
        elif label == "ERROR":
            lines.append(f"  ERROR        {name} ({resource} could not run; see the local dbt log)")
    return lines, counts


def report(db_path: Path) -> None:
    """Log the summary of the last dbt run against db_path."""
    run_results = artifacts_dir(db_path) / "target" / "run_results.json"
    if not run_results.exists():
        raise UserInputError(f"no dbt run recorded for {config.show_path(db_path)}")
    lines, counts = summarize(run_results)
    log.info("last dbt run on %s", config.show_path(db_path))
    for line in lines:
        log.info(line)
    totals = " ".join(f"{k}={v}" for k, v in counts.items())
    log.info("Done. %s TOTAL=%d", totals, sum(counts.values()))
    if counts["ERROR"]:
        raise ChecksFailedError(f"{counts['ERROR']} dbt models or tests failed")


def parse_project(target_path: Path) -> Path:
    """Write dbt's manifest.json (models, tests and their SQL; no data) and return its path."""
    from dbt.cli.main import dbtRunner

    previous = os.environ.get(config.DB_PATH_ENV)
    os.environ.setdefault(config.DB_PATH_ENV, str(config.TMP_SAMPLE_DB))  # parse never opens it
    args = [
        "parse",
        "--project-dir", str(config.DBT_DIR),
        "--profiles-dir", str(config.DBT_DIR),
        "--target-path", str(target_path),
        "--log-path", str(target_path / "logs"),
        "--log-level", "none",
    ]  # fmt: skip
    try:
        result = dbtRunner().invoke(args)
    finally:
        if previous is None:
            os.environ.pop(config.DB_PATH_ENV, None)
    if not result.success:
        raise ToolFailedError(
            "dbt could not parse the project",
            hint="run `uv run amex-pipeline dbt --verbose parse` to see why",
        )
    return target_path / "manifest.json"


def run_dbt(db_path: Path, dbt_args: list[str], verbose: bool, load_hint: str) -> None:
    from dbt.cli.main import dbtRunner  # slow import; only needed here

    if not dbt_args:
        raise UserInputError("no dbt command given", hint="e.g. `uv run amex-pipeline dbt build`")
    check_raw_tables(db_path, load_hint)

    artifacts = artifacts_dir(db_path)
    os.environ[config.DB_PATH_ENV] = str(db_path.resolve())
    is_run = dbt_args[0] in RUN_COMMANDS
    quiet = is_run and not verbose
    args = [
        *dbt_args,
        "--project-dir", str(config.DBT_DIR),
        "--profiles-dir", str(config.DBT_DIR),
        "--target-path", str(artifacts / "target"),
        "--log-path", str(artifacts / "logs"),
        *(["--log-level", "none"] if quiet else []),
    ]  # fmt: skip
    log.debug("dbt %s on %s (quiet=%s)", " ".join(dbt_args), config.show_path(db_path), quiet)

    try:
        result = dbtRunner().invoke(args)
    except duckdb.Error as err:
        raise ToolFailedError(f"dbt hit a database error ({type(err).__name__})") from err

    if result.exception is not None:
        raise ToolFailedError(
            f"dbt could not run ({type(result.exception).__name__})",
            hint="re-run with --verbose to see dbt's own output (not paste-safe)",
        )
    if is_run:
        report(db_path)
    elif not result.success:
        raise ChecksFailedError(f"dbt {dbt_args[0]} failed")
