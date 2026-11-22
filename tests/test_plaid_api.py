import json
import os
import stat

import httpx
import pytest

from amex_pipeline.errors import EXIT_EXTERNAL, EXIT_USER_ERROR, UserInputError
from amex_pipeline.plaid_api import tokens
from amex_pipeline.plaid_api.client import PlaidClient, PlaidError
from amex_pipeline.plaid_api.credentials import load_credentials

TOKEN = "access-sandbox-11111111-2222-3333-4444-555555555555"


def _client(handler, sleeps=None):
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return PlaidClient(
        load_credentials(), TOKEN, http, sleep=(sleeps if sleeps is not None else []).append
    )


def test_missing_env_vars_are_named():
    with pytest.raises(UserInputError, match="PLAID_CLIENT_ID"):
        load_credentials()


def test_secrets_are_hidden_from_repr(plaid_env):
    creds = load_credentials()
    assert "test-secret" not in repr(creds) and "test-client-id" not in repr(creds)
    client = _client(lambda r: httpx.Response(200, json={}))
    assert TOKEN not in repr(client) and "test-secret" not in repr(client)


def test_token_round_trips_through_the_keychain(fake_keychain):
    assert tokens.load_token() is None
    tokens.save_token(TOKEN + "\n")
    assert tokens.load_token() == TOKEN
    assert tokens.delete_token() and tokens.load_token() is None


def test_only_access_tokens_are_accepted():
    with pytest.raises(UserInputError, match="doesn't look like a Plaid access token"):
        tokens.save_token("public-sandbox-abc")


def test_token_file_is_private_and_skips_the_keychain(tmp_path, monkeypatch, fake_keychain):
    path = tmp_path / "state" / "access_token"
    monkeypatch.setenv("AMEX_TOKEN_FILE", str(path))
    tokens.save_token(TOKEN)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert tokens.load_token() == TOKEN and not fake_keychain.items


def test_token_file_readable_by_others_is_refused(tmp_path, monkeypatch):
    path = tmp_path / "access_token"
    path.write_text(TOKEN)
    os.chmod(path, 0o644)
    monkeypatch.setenv("AMEX_TOKEN_FILE", str(path))
    with pytest.raises(UserInputError, match="can be read by other users"):
        tokens.load_token()


def test_token_for_another_environment_is_refused(plaid_env, monkeypatch):
    monkeypatch.setenv("PLAID_ENV", "production")
    with pytest.raises(UserInputError, match="isn't for PLAID_ENV=production"):
        PlaidClient(load_credentials(), TOKEN)


def test_credentials_and_token_go_in_the_body(plaid_env):
    seen = {}

    def handler(request):
        seen.update(json.loads(request.content), url=str(request.url))
        return httpx.Response(200, json={"ok": True})

    assert _client(handler).post("/item/get", {"x": 1}) == {"ok": True}
    assert seen["url"] == "https://sandbox.plaid.com/item/get"
    assert seen["access_token"] == TOKEN and seen["secret"] == "test-secret" and seen["x"] == 1


def test_server_errors_and_rate_limits_are_retried(plaid_env):
    responses = iter(
        [httpx.Response(500), httpx.Response(429, json={}), httpx.Response(200, json={})]
    )
    sleeps = []
    assert _client(lambda r: next(responses), sleeps).post("/item/get") == {}
    assert len(sleeps) == 2


def test_plaid_errors_keep_codes_and_drop_messages(plaid_env):
    body = {
        "error_type": "ITEM_ERROR",
        "error_code": "ITEM_LOGIN_REQUIRED",
        "error_message": "secret detail MARKER9",
        "display_message": "MARKER9",
        "request_id": "req123",
    }
    with pytest.raises(PlaidError) as err:
        _client(lambda r: httpx.Response(400, json=body)).post("/transactions/sync")
    assert "ITEM_ERROR/ITEM_LOGIN_REQUIRED" in err.value.message and "req123" in err.value.message
    assert "MARKER9" not in err.value.message + (err.value.hint or "")
    assert err.value.exit_code == EXIT_USER_ERROR and "update mode" in err.value.hint


def test_unknown_plaid_errors_are_external_and_odd_codes_are_replaced(plaid_env):
    body = {"error_type": "API_ERROR", "error_code": "<script>x</script>", "request_id": "r"}
    with pytest.raises(PlaidError) as err:
        _client(lambda r: httpx.Response(400, json=body)).post("/item/get")
    assert err.value.exit_code == EXIT_EXTERNAL and "<script>" not in err.value.message
