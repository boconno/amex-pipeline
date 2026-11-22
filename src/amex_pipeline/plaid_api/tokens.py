"""The Plaid access token for your linked card: in the macOS Keychain, or a private file.

Plaid access tokens don't expire or rotate; they work until the Item is removed. So the
token is as sensitive as a password, and exactly one machine should hold it.

Where it lives:
- macOS (default): Keychain item (service "amex-pipeline", account "plaid-access-token").
- Elsewhere, e.g. the Raspberry Pi: set AMEX_TOKEN_FILE to a path outside the repo. The
  file is created readable by its owner only (0600), and refused if anyone else can
  read it, like SSH does with private keys.
Never in the repo, never logged, never printed.
"""

import os
import stat
from pathlib import Path

import keyring
import keyring.errors

from amex_pipeline.errors import UserInputError

KEYCHAIN_SERVICE = "amex-pipeline"
KEYCHAIN_ACCOUNT = "plaid-access-token"
TOKEN_FILE_ENV = "AMEX_TOKEN_FILE"
TOKEN_PREFIXES = ("access-sandbox-", "access-production-")
SET_TOKEN_HINT = "run `amex-pipeline auth set-token` and paste the token when asked"
_KEYCHAIN_HINT = "allow access if macOS asks, or check the Keychain Access app"


def token_file() -> Path | None:
    """The token file from AMEX_TOKEN_FILE, or None to use the macOS Keychain."""
    path = os.environ.get(TOKEN_FILE_ENV, "").strip()
    return Path(path) if path else None


def token_environment(token: str) -> str:
    """'sandbox' or 'production', from the token's public prefix."""
    for prefix in TOKEN_PREFIXES:
        if token.startswith(prefix):
            return prefix.split("-")[1]
    raise UserInputError(
        "that doesn't look like a Plaid access token (it should start with 'access-')"
    )


def _read_file(path: Path) -> str | None:
    try:
        mode = path.stat().st_mode
    except FileNotFoundError:
        return None
    if mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise UserInputError(
            f"the token file {TOKEN_FILE_ENV} points to can be read by other users",
            hint=f'make it private: chmod 600 "${TOKEN_FILE_ENV}"',
        )
    return path.read_text().strip()


def _write_file(path: Path, text: str) -> None:
    """Write atomically, so a crash never leaves a half-written token."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.chmod(temp, 0o600)  # also when the .tmp file was left over with other permissions
    os.replace(temp, path)


def load_token() -> str | None:
    path = token_file()
    if path is not None:
        return _read_file(path) or None
    try:
        return keyring.get_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT) or None
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not read the macOS Keychain", hint=_KEYCHAIN_HINT) from err


def require_token() -> str:
    token = load_token()
    if token is None:
        raise UserInputError("no Plaid access token saved", hint=SET_TOKEN_HINT)
    return token


def save_token(token: str) -> None:
    token = token.strip()
    token_environment(token)  # refuse anything that isn't an access token
    path = token_file()
    if path is not None:
        _write_file(path, token)
        return
    try:
        keyring.set_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT, token)
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not save to the macOS Keychain", hint=_KEYCHAIN_HINT) from err


def delete_token() -> bool:
    """Remove this machine's copy of the token. Returns False if there was none.
    The token keeps working at Plaid until the Item is removed."""
    path = token_file()
    if path is not None:
        try:
            path.unlink()
        except FileNotFoundError:
            return False
        return True
    try:
        keyring.delete_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
    except keyring.errors.PasswordDeleteError:
        return False
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not update the macOS Keychain", hint=_KEYCHAIN_HINT) from err
    return True
