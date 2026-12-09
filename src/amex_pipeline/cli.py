"""Command-line entry point: `uv run amex-pipeline <command>`.

Every command runs through `run()`, the single place where errors are caught, logged
without data values, and turned into an exit code (see errors.py).
"""

import argparse
import logging
import os
import shutil
import sys
import time
from pathlib import Path

from amex_pipeline import config, dbt_runner, metrics_report, review
from amex_pipeline.db import connect
from amex_pipeline.errors import (
    EXIT_BUG,
    EXIT_INTERRUPTED,
    EXIT_OK,
    PipelineError,
    UserInputError,
    safe_location,
    safe_traceback,
)
from amex_pipeline.ingest.plaid_sync import load_sync_pages
from amex_pipeline.ingest.rules import load_rules
from amex_pipeline.logs import FILE_ONLY_LOGGER_NAME, log_file, setup_logging
from amex_pipeline.orchestration import home
from amex_pipeline.plaid_api import tokens
from amex_pipeline.plaid_api.client import PlaidClient, make_http_client
from amex_pipeline.plaid_api.credentials import load_credentials
from amex_pipeline.plaid_api.sync import item_status, sync_transactions
from amex_pipeline.synthetic.generate import DEFAULT_DAYS, DEFAULT_SEED, generate

log = logging.getLogger("amex_pipeline.cli")


def plaid_client(http) -> PlaidClient:
    return PlaidClient(load_credentials(), tokens.require_token(), http)


def _where_token() -> str:
    return "the token file ($AMEX_TOKEN_FILE)" if tokens.token_file() else "the macOS Keychain"


def _fetch(args: argparse.Namespace) -> None:
    sync_dir = config.SYNC_DIRS["real"]
    with make_http_client() as http:
        sync_transactions(plaid_client(http), sync_dir, config.STATE_DIR)
    log.info("saved to %s", config.show_path(sync_dir))
    log.info("next: run `load --source real` to load the saved pages into the database")


def _auth_set_token(args: argparse.Namespace) -> None:
    import getpass

    # Read without echo, so the token never appears on screen or in shell history.
    token = sys.stdin.readline() if args.stdin else getpass.getpass("Plaid access token: ")
    tokens.save_token(token)
    environment = tokens.token_environment(token.strip())
    log.info("saved a %s access token to %s", environment, _where_token())


def _auth_status(args: argparse.Namespace) -> None:
    token = tokens.load_token()
    if token is None:
        raise UserInputError("no Plaid access token saved", hint=tokens.SET_TOKEN_HINT)
    log.info("access token: saved in %s (%s)", _where_token(), tokens.token_environment(token))


def _auth_check(args: argparse.Namespace) -> None:
    with make_http_client() as http:
        status = item_status(plaid_client(http))
    log.info("Plaid API reachable; Item at institution %s", status["institution_id"])
    log.info("products: %s", " ".join(status["products"]) or "(none reported)")
    log.info("Item error: %s", status["error_code"])


def _auth_forget(args: argparse.Namespace) -> None:
    removed = tokens.delete_token()
    log.info(
        "removed this machine's copy of the token (it still works at Plaid until the Item "
        "is removed)"
        if removed
        else "no saved token to remove"
    )


def _source(args: argparse.Namespace) -> str:
    return getattr(args, "source", None) or config.current_source()


def load_into(db_path: Path, source: str, rules_file: Path | None = None) -> dict[str, int]:
    with connect(db_path) as conn:
        counts = load_sync_pages(conn, config.SYNC_DIRS[source])
        counts |= load_rules(conn, rules_file or config.RULES_FILES[source])
    for table, rows in counts.items():
        log.info("loaded %4d rows into %s", rows, table)
    log.info("database: %s", config.show_path(db_path))
    return counts


def _generate_sample(args: argparse.Namespace) -> None:
    out_dir = config.SYNC_DIRS["sample"]
    counts = generate(out_dir, days=args.days, seed=args.seed)
    for name, records in counts.items():
        log.info("wrote %4d change records to %s/%s", records, config.show_path(out_dir), name)


def _load(args: argparse.Namespace) -> None:
    source = _source(args)
    load_into(config.DB_PATHS[source], source)


def _build_sample_db(args: argparse.Namespace) -> None:
    db_path = Path(args.db)
    if config.is_inside_data_dir(db_path):
        raise UserInputError(
            "refusing to put the throwaway sample database inside data/",
            hint="choose a path outside data/, or leave out --db",
        )
    load_into(db_path, "sample")


def _target_db(args: argparse.Namespace) -> tuple[Path, str]:
    """The database a dbt/report command points at, and the command that builds it."""
    if args.tmp_sample:
        return config.TMP_SAMPLE_DB, "run `uv run amex-pipeline build-sample-db` first"
    if args.db:
        return Path(args.db), "load data into that database first"
    source = _source(args)
    return config.DB_PATHS[source], f"run `uv run amex-pipeline load --source {source}` first"


def _dbt(args: argparse.Namespace) -> None:
    db_path, load_hint = _target_db(args)
    dbt_runner.run_dbt(db_path, args.dbt_args, verbose=args.verbose, load_hint=load_hint)


def _report(args: argparse.Namespace) -> None:
    db_path, _ = _target_db(args)
    dbt_runner.report(db_path)


def _metrics_report(args: argparse.Namespace) -> None:
    db_path, _ = _target_db(args)
    metrics_report.write_report(db_path, Path(args.out))


def _category_stats(args: argparse.Namespace) -> None:
    review.category_stats(_target_db(args)[0])


def _review_merchants(args: argparse.Namespace) -> None:
    review.review_merchants(_target_db(args)[0], args.limit)


def _ui(args: argparse.Namespace) -> None:
    command = home.dagster_dev_command()
    if shutil.which(command[0]) is None:
        raise UserInputError("dagster isn't installed", hint="run `uv sync`")
    dagster_home = home.prepare_dagster_home(home.dagster_home())
    os.environ["DAGSTER_HOME"] = str(dagster_home)
    log.info("Dagster's history and logs: %s (local only)", config.show_path(dagster_home))
    log.info("starting the Dagster UI at http://127.0.0.1:3000 (Ctrl+C to stop)")
    os.execvp(command[0], [*command, "--host", "127.0.0.1"])


def _add_db_options(parser: argparse.ArgumentParser) -> None:
    target = parser.add_mutually_exclusive_group()
    target.add_argument(
        "--source", choices=config.SOURCES, help="sample or real (default: $AMEX_SOURCE or sample)"
    )
    target.add_argument("--db", help="path to any DuckDB file")
    target.add_argument(
        "--tmp-sample", action="store_true", help="the database made by build-sample-db"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="amex-pipeline")
    parser.add_argument(
        "--debug",
        action="store_true",
        help="also write full error details to the local log file (may contain data values)",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    gen = commands.add_parser("generate-sample", help="regenerate the synthetic sample data")
    gen.add_argument("--days", type=int, default=DEFAULT_DAYS)
    gen.add_argument("--seed", type=int, default=DEFAULT_SEED)
    gen.set_defaults(func=_generate_sample)

    load = commands.add_parser("load", help="load saved sync pages and category rules into DuckDB")
    load.add_argument(
        "--source", choices=config.SOURCES, help="sample or real (default: $AMEX_SOURCE or sample)"
    )
    load.set_defaults(func=_load)

    sample_db = commands.add_parser(
        "build-sample-db", help="load sample_data/ into a throwaway database outside data/"
    )
    sample_db.add_argument("--db", default=str(config.TMP_SAMPLE_DB), help="default: %(default)s")
    sample_db.set_defaults(func=_build_sample_db)

    dbt = commands.add_parser("dbt", help="run a dbt command and print a paste-safe summary")
    _add_db_options(dbt)
    dbt.add_argument(
        "--verbose",
        action="store_true",
        help="show dbt's own output instead of the summary (not paste-safe)",
    )
    dbt.add_argument("dbt_args", nargs=argparse.REMAINDER, help="e.g. build, test, run")
    dbt.set_defaults(func=_dbt)

    rep = commands.add_parser("report", help="re-print the summary of the last dbt run")
    _add_db_options(rep)
    rep.set_defaults(func=_report)

    metrics = commands.add_parser(
        "metrics-report",
        help="write an HTML report of spending metrics (real amounts: for your eyes only)",
    )
    _add_db_options(metrics)
    metrics.add_argument(
        "--out",
        default=str(metrics_report.DEFAULT_OUT),
        help="where to write it (default: data/reports/spend-metrics.html)",
    )
    metrics.set_defaults(func=_metrics_report)

    stats = commands.add_parser(
        "category-stats", help="counts of how purchases were categorized (safe to share)"
    )
    _add_db_options(stats)
    stats.set_defaults(func=_category_stats)

    merchants = commands.add_parser(
        "review-merchants",
        help="top merchants with no rule yet, to write rules (private: shows merchant names)",
    )
    _add_db_options(merchants)
    merchants.add_argument("--limit", type=int, default=30, help="how many (default 30)")
    merchants.set_defaults(func=_review_merchants)

    fetch = commands.add_parser(
        "fetch", help="sync new transactions from Plaid into data/raw/plaid/sync/ (real data)"
    )
    fetch.set_defaults(func=_fetch)

    auth = commands.add_parser(
        "auth", help="the Plaid access token (Keychain, or $AMEX_TOKEN_FILE on the Pi)"
    )
    auth_commands = auth.add_subparsers(dest="auth_command", required=True)
    set_token = auth_commands.add_parser(
        "set-token", help="save an existing access token (asked for without echo)"
    )
    set_token.add_argument(
        "--stdin", action="store_true", help="read the token from standard input instead"
    )
    set_token.set_defaults(func=_auth_set_token)
    status = auth_commands.add_parser("status", help="is a token saved? (never its value)")
    status.set_defaults(func=_auth_status)
    check = auth_commands.add_parser("check", help="call /item/get to prove the token works")
    check.set_defaults(func=_auth_check)
    forget = auth_commands.add_parser("forget", help="delete this machine's copy of the token")
    forget.set_defaults(func=_auth_forget)

    ui = commands.add_parser("ui", help="start Dagster's web UI on 127.0.0.1 only")
    ui.set_defaults(func=_ui)
    return parser


def run(args: argparse.Namespace) -> int:
    """Run one command; never let an exception (or its message) reach the console."""
    started = time.monotonic()
    log.debug("start: %s", args.command)
    try:
        args.func(args)
        code = EXIT_OK
    except PipelineError as err:
        log.error(err.message)
        if err.hint:
            log.info("hint: %s", err.hint)
        code = err.exit_code
    except KeyboardInterrupt:
        log.error("interrupted")
        code = EXIT_INTERRUPTED
    except Exception as err:
        log.error("unexpected %s at %s", type(err).__name__, safe_location(err))
        log.info(
            "hint: this is a bug in amex-pipeline, not a problem with your data. "
            "Re-run with --debug to write full details to %s (local only; may contain "
            "data values, so don't share it)",
            config.show_path(log_file()),
        )
        log.debug("traceback (messages removed):\n  %s", "\n  ".join(safe_traceback(err)))
        if args.debug:
            logging.getLogger(FILE_ONLY_LOGGER_NAME).error("full error", exc_info=err)
        code = EXIT_BUG
    log.debug("end: %s exit=%d in %.1fs", args.command, code, time.monotonic() - started)
    return code


def main() -> None:
    args = build_parser().parse_args()
    setup_logging()
    sys.exit(run(args))
