"""Your Plaid app's credentials, read from environment variables only.

Set PLAID_CLIENT_ID, PLAID_SECRET and PLAID_ENV in your shell, or keep them in a
git-ignored .env file and run commands with `uv run --env-file .env ...`. On the
Raspberry Pi, systemd reads them from /etc/amex-pipeline/secrets.env.
The values are never logged or printed.
"""

import os
from dataclasses import dataclass, field

from amex_pipeline.errors import UserInputError

ENV_CLIENT_ID = "PLAID_CLIENT_ID"
ENV_SECRET = "PLAID_SECRET"
ENV_ENVIRONMENT = "PLAID_ENV"

HOSTS = {
    "sandbox": "https://sandbox.plaid.com",
    "production": "https://production.plaid.com",
}


@dataclass(frozen=True)
class AppCredentials:
    client_id: str = field(repr=False)
    secret: str = field(repr=False)
    environment: str

    @property
    def base_url(self) -> str:
        return HOSTS[self.environment]


def load_credentials() -> AppCredentials:
    names = (ENV_CLIENT_ID, ENV_SECRET, ENV_ENVIRONMENT)
    values = {name: os.environ.get(name, "").strip() for name in names}
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise UserInputError(
            f"missing environment variables: {missing}",
            hint="set them in your shell, or run `uv run --env-file .env amex-pipeline ...`",
        )
    if values[ENV_ENVIRONMENT] not in HOSTS:
        raise UserInputError(f"{ENV_ENVIRONMENT} must be one of {sorted(HOSTS)}")
    return AppCredentials(
        client_id=values[ENV_CLIENT_ID],
        secret=values[ENV_SECRET],
        environment=values[ENV_ENVIRONMENT],
    )
