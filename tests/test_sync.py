import datetime as dt
import json

import httpx
import pytest

from amex_pipeline.errors import ExternalServiceError
from amex_pipeline.plaid_api.client import PlaidClient, PlaidError
from amex_pipeline.plaid_api.credentials import load_credentials
from amex_pipeline.plaid_api.sync import MUTATION_ERROR, load_cursor, sync_transactions

TOKEN = "access-sandbox-11111111-2222-3333-4444-555555555555"
NOW = dt.datetime(2026, 11, 22, 18, 0, tzinfo=dt.UTC)


def _page(n_added, next_cursor, has_more, removed=0):
    return {
        "added": [{"transaction_id": f"t{next_cursor}{i}"} for i in range(n_added)],
        "modified": [],
        "removed": [{"transaction_id": f"r{i}"} for i in range(removed)],
        "next_cursor": next_cursor,
        "has_more": has_more,
    }


class FakePlaid:
    """Serves pages by request cursor; records the cursors asked for."""

    def __init__(self, pages):
        self.pages = pages  # {request cursor or None: response (dict) or error body}
        self.cursors = []

    def __call__(self, request):
        cursor = json.loads(request.content).get("cursor")
        self.cursors.append(cursor)
        response = self.pages[cursor]
        if callable(response):
            response = response()
        if "error_code" in response:
            return httpx.Response(400, json=response)
        return httpx.Response(200, json=response)


def _sync(fake, tmp_path, now=NOW):
    client = PlaidClient(
        load_credentials(), TOKEN, httpx.Client(transport=httpx.MockTransport(fake)), sleep=print
    )
    return sync_transactions(client, tmp_path / "sync", tmp_path / "state", now=now)


@pytest.fixture(autouse=True)
def _env(plaid_env):
    pass


def test_first_sync_follows_every_page_then_saves_the_cursor(tmp_path):
    fake = FakePlaid({None: _page(3, "c1", True), "c1": _page(2, "c2", False, removed=1)})
    result = _sync(fake, tmp_path)
    assert (result.pages, result.added, result.removed, result.first_sync) == (2, 5, 1, True)
    files = sorted(p.name for p in (tmp_path / "sync").iterdir())
    assert files == ["2026-11-22T180000Z-001.json", "2026-11-22T180000Z-002.json"]
    assert load_cursor(tmp_path / "state") == "c2"


def test_next_sync_starts_from_the_saved_cursor(tmp_path):
    _sync(FakePlaid({None: _page(1, "c1", False)}), tmp_path)
    fake = FakePlaid({"c1": _page(0, "c1", False)})
    result = _sync(fake, tmp_path, now=NOW + dt.timedelta(days=1))
    assert fake.cursors == ["c1"] and not result.first_sync and result.added == 0


def test_mutation_during_pagination_restarts_from_the_start_cursor(tmp_path):
    mutation = {"error_type": "TRANSACTIONS_ERROR", "error_code": MUTATION_ERROR, "request_id": "r"}
    answers = iter([mutation, _page(2, "c2", False)])
    fake = FakePlaid({None: _page(3, "c1", True), "c1": lambda: next(answers)})
    result = _sync(fake, tmp_path)
    assert fake.cursors == [None, "c1", None, "c1"]
    assert result.restarts == 1 and result.added == 5 and result.pages == 2


def test_failure_saves_no_pages_and_keeps_the_old_cursor(tmp_path):
    _sync(FakePlaid({None: _page(1, "c1", False)}), tmp_path)
    error = {"error_type": "API_ERROR", "error_code": "INTERNAL_SERVER_ERROR", "request_id": "r"}
    fake = FakePlaid({"c1": _page(2, "c2", True), "c2": error})
    with pytest.raises(PlaidError):
        _sync(fake, tmp_path, now=NOW + dt.timedelta(days=1))
    assert [p.name for p in (tmp_path / "sync").iterdir()] == ["2026-11-22T180000Z-001.json"]
    assert load_cursor(tmp_path / "state") == "c1"


def test_leftover_temporary_folders_are_cleaned_up(tmp_path):
    leftover = tmp_path / "sync" / ".tmp-2026-01-01T000000Z"
    leftover.mkdir(parents=True)
    (leftover / "x.json").write_text("{}")
    _sync(FakePlaid({None: _page(1, "c1", False)}), tmp_path)
    assert not leftover.exists()


def test_unexpected_response_format_is_an_external_error(tmp_path):
    fake = FakePlaid({None: {"added": "nope", "next_cursor": "c", "has_more": False}})
    with pytest.raises(ExternalServiceError, match="unexpected"):
        _sync(fake, tmp_path)


def test_a_repeating_cursor_stops_the_loop(tmp_path):
    fake = FakePlaid({None: _page(1, "c1", True), "c1": _page(1, "c1", True)})
    with pytest.raises(ExternalServiceError, match="stopped to be safe"):
        _sync(fake, tmp_path)
