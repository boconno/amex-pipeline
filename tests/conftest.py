import keyring
import keyring.backend
import keyring.errors
import pytest


class MemoryKeyring(keyring.backend.KeyringBackend):
    """In-memory stand-in for the macOS Keychain."""

    priority = 1

    def __init__(self):
        super().__init__()
        self.items = {}

    def get_password(self, service, username):
        return self.items.get((service, username))

    def set_password(self, service, username, password):
        self.items[(service, username)] = password

    def delete_password(self, service, username):
        if (service, username) not in self.items:
            raise keyring.errors.PasswordDeleteError("not found")
        del self.items[(service, username)]


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    """Keep test runs out of data/logs/, off real credentials and on the fake Keychain."""
    monkeypatch.setenv("AMEX_LOG_DIR", str(tmp_path / "logs"))
    for name in ("AMEX_SOURCE", "AMEX_TOKEN_FILE", "PLAID_CLIENT_ID", "PLAID_SECRET", "PLAID_ENV"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(autouse=True)
def fake_keychain():
    """Tests never touch the real Keychain."""
    backend = MemoryKeyring()
    keyring.set_keyring(backend)
    return backend


@pytest.fixture
def plaid_env(monkeypatch):
    monkeypatch.setenv("PLAID_CLIENT_ID", "test-client-id")
    monkeypatch.setenv("PLAID_SECRET", "test-secret")
    monkeypatch.setenv("PLAID_ENV", "sandbox")
