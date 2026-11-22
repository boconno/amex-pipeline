"""End-to-end check that planted values never appear in console output or logs.

Builds a sample database, plants a marker in values that dbt's checks will trip over,
runs `amex-pipeline dbt build` as a real subprocess, and searches everything it printed
or wrote.
"""

import os
import subprocess
import sys

import duckdb

from amex_pipeline.errors import EXIT_CHECKS_FAILED

MARKER = "LEAKCHECK4242"


def _cli(*args, env):
    return subprocess.run(
        [sys.executable, "-m", "amex_pipeline", *args], capture_output=True, text=True, env=env
    )


def _plant_markers(db_path):
    con = duckdb.connect(str(db_path))
    events = "raw.plaid_transaction_events"
    # Duplicate key, unknown category in a rule, bad change type and a marker merchant.
    con.execute(f"UPDATE {events} SET change_type = '{MARKER}' WHERE rowid = 1")
    con.execute(
        f"UPDATE {events} SET merchant_name = '{MARKER}', name = '{MARKER}' WHERE rowid = 2"
    )
    con.execute(f"UPDATE {events} SET amount = '4242424' WHERE rowid = 3")
    con.execute(f"UPDATE raw.category_rules SET category = '{MARKER}' WHERE rowid = 1")
    con.execute(f"UPDATE raw.plaid_accounts SET account_id = '{MARKER}'")
    con.execute(f"INSERT INTO raw.plaid_accounts (account_id) VALUES ('{MARKER}')")
    con.close()


def test_planted_values_never_reach_output_or_logs(tmp_path):
    env = {**os.environ, "AMEX_LOG_DIR": str(tmp_path / "logs")}
    db = tmp_path / "db" / "sample.duckdb"
    assert _cli("build-sample-db", "--db", str(db), env=env).returncode == 0
    _plant_markers(db)

    for args in (["dbt", "--db", str(db), "build"], ["report", "--db", str(db)]):
        result = _cli(*args, env=env)
        assert result.returncode == EXIT_CHECKS_FAILED, result.stdout
        assert "ERROR" in result.stdout  # the planted problems were caught
        for text in (result.stdout, result.stderr):
            assert MARKER not in text and "4242424" not in text

    written = [p for p in tmp_path.rglob("*") if p.is_file() and p.suffix in {".log", ".json"}]
    assert any(p.name == "pipeline.log" for p in written)
    for path in written:
        text = path.read_text(errors="ignore")
        assert MARKER not in text and "4242424" not in text, f"marker found in {path.name}"


def test_credentials_tokens_and_plaid_errors_never_reach_output_or_logs(
    monkeypatch, capsys, tmp_path
):
    """fetch and auth commands with secrets and a Plaid error body that contain the marker."""
    import httpx

    from amex_pipeline import cli, config
    from amex_pipeline.logs import log_file
    from amex_pipeline.plaid_api import tokens

    token = f"access-sandbox-{MARKER}"
    monkeypatch.setenv("PLAID_CLIENT_ID", f"id-{MARKER}")
    monkeypatch.setenv("PLAID_SECRET", f"secret-{MARKER}")
    monkeypatch.setenv("PLAID_ENV", "sandbox")
    tokens.save_token(token)
    monkeypatch.setattr(config, "SYNC_DIRS", {**config.SYNC_DIRS, "real": tmp_path / "sync"})
    monkeypatch.setattr(config, "STATE_DIR", tmp_path / "state")

    def handler(request):
        return httpx.Response(
            400,
            json={
                "error_type": "INVALID_INPUT",
                "error_code": "INVALID_FIELD",
                "error_message": f"bad value {MARKER}",
                "display_message": MARKER,
                "request_id": "req-1",
            },
        )

    monkeypatch.setattr(
        cli, "make_http_client", lambda: httpx.Client(transport=httpx.MockTransport(handler))
    )
    for argv in (["fetch"], ["auth", "status"], ["auth", "check"], ["--debug", "auth", "check"]):
        cli.setup_logging()
        cli.run(cli.build_parser().parse_args(argv))
    output = capsys.readouterr()
    assert "INVALID_FIELD" in output.out  # the error was reported...
    for text in (output.out, output.err, log_file().read_text()):
        assert MARKER not in text  # ...without the secrets or Plaid's message
    assert not list((tmp_path / "sync").glob("*.json"))  # a failed fetch saves nothing
