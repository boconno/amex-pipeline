"""Requests to the Plaid API: JSON POSTs with credentials in the body.

- Retries network errors, HTTP 5xx and rate limits (HTTP 429) a few times with a growing
  pause.
- Plaid errors are reported by error_type, error_code and request_id only. Plaid's
  error_message and display_message can quote request details, so they are dropped.
  request_id is safe to share and is what Plaid support asks for.
Logs only API paths, status codes and counts; never credentials, tokens or bodies.
"""

import logging
import time
from collections.abc import Callable

import httpx

from amex_pipeline.errors import ExternalServiceError, PipelineError, UserInputError
from amex_pipeline.plaid_api.credentials import AppCredentials
from amex_pipeline.plaid_api.tokens import SET_TOKEN_HINT, token_environment

MAX_ATTEMPTS = 4
RELINK_HINT = (
    "the card's connection needs you to sign in to Amex again: reconnect it with Plaid "
    "Link in update mode (this keeps the same Item and doesn't use a Trial slot)"
)
# Plaid error codes that you need to fix yourself, with what to do.
USER_ERRORS = {
    "ITEM_LOGIN_REQUIRED": RELINK_HINT,
    "PENDING_EXPIRATION": RELINK_HINT,
    "INVALID_ACCESS_TOKEN": SET_TOKEN_HINT,
    "INVALID_API_KEYS": "check PLAID_CLIENT_ID and PLAID_SECRET for this PLAID_ENV",
    "ITEM_NOT_FOUND": "the Item was removed at Plaid; link the card again",
}

log = logging.getLogger(__name__)


class PlaidError(PipelineError):
    """An error response from Plaid, holding only its codes and request ID."""

    def __init__(self, path: str, status: int, body: object):
        body = body if isinstance(body, dict) else {}
        self.error_type = _code(body.get("error_type"))
        self.error_code = _code(body.get("error_code"))
        self.request_id = _code(body.get("request_id"))
        message = (
            f"Plaid returned HTTP {status} for {path}: "
            f"{self.error_type}/{self.error_code} (request_id {self.request_id})"
        )
        hint = USER_ERRORS.get(self.error_code)
        super().__init__(message, hint=hint)
        self.exit_code = (UserInputError if hint else ExternalServiceError).exit_code


def _code(value: object) -> str:
    """Plaid codes are short upper-case words; anything else is replaced."""
    text = str(value or "")
    if text and len(text) <= 64 and all(c.isalnum() or c in "_-" for c in text):
        return text
    return "unknown"


def make_http_client() -> httpx.Client:
    return httpx.Client(timeout=60, follow_redirects=False)


class PlaidClient:
    def __init__(
        self,
        creds: AppCredentials,
        access_token: str,
        http: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if token_environment(access_token) != creds.environment:
            raise UserInputError(
                f"the saved access token isn't for PLAID_ENV={creds.environment}",
                hint="set PLAID_ENV to match the token, or save the right token",
            )
        self.creds = creds
        self._access_token = access_token
        self.http = http or make_http_client()
        self.sleep = sleep

    def __repr__(self) -> str:
        return f"PlaidClient(environment={self.creds.environment!r})"

    def post(self, path: str, body: dict | None = None) -> dict:
        """POST to a Plaid endpoint like '/transactions/sync' and return the JSON body."""
        payload = {
            "client_id": self.creds.client_id,
            "secret": self.creds.secret,
            "access_token": self._access_token,
            **(body or {}),
        }
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                response = self.http.post(self.creds.base_url + path, json=payload)
            except httpx.HTTPError as err:
                if attempt == MAX_ATTEMPTS:
                    raise ExternalServiceError(
                        f"could not reach the Plaid API ({type(err).__name__})",
                        hint="check your internet connection and try again",
                    ) from None
                self._pause(2**attempt, f"network error on {path}")
                continue

            status = response.status_code
            log.debug("POST %s -> HTTP %d", path, status)
            try:
                data = response.json()
            except ValueError:
                data = None
            if (status == 429 or status >= 500) and attempt < MAX_ATTEMPTS:
                self._pause(2 ** (attempt + 1), f"Plaid returned HTTP {status} on {path}")
                continue
            if not response.is_success:
                raise PlaidError(path, status, data)
            if not isinstance(data, dict):
                raise ExternalServiceError(f"Plaid sent a non-JSON response for {path}")
            return data
        raise ExternalServiceError(f"Plaid kept failing for {path}")

    def _pause(self, seconds: float, why: str) -> None:
        log.info("%s; waiting %d seconds", why, seconds)
        self.sleep(seconds)
