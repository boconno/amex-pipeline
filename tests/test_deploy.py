"""Checks on the Raspberry Pi deployment files (they can't run here, so check what we can)."""

import shutil
import subprocess
from pathlib import Path

import pytest

from amex_pipeline import config

DEPLOY = config.PROJECT_ROOT / "deploy" / "raspberry-pi"
SERVICES = ["amex-dagster-daemon.service", "amex-dagster-web.service"]
SCRIPTS = ["setup.sh", "update.sh", "amex-run"]


def _settings(path: Path) -> dict[str, list[str]]:
    settings: dict[str, list[str]] = {}
    for line in path.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#") and not line.startswith("["):
            key, _, value = line.partition("=")
            settings.setdefault(key.strip(), []).append(value.strip())
    return settings


@pytest.mark.parametrize("service", SERVICES)
def test_services_run_sandboxed_as_the_service_user(service):
    unit = _settings(DEPLOY / service)
    assert unit["User"] == ["amex"] and unit["Group"] == ["amex"]
    for key, value in {
        "NoNewPrivileges": "yes",
        "ProtectSystem": "strict",
        "ProtectHome": "yes",
        "PrivateTmp": "yes",
        "PrivateDevices": "yes",
        "UMask": "0077",
        "CapabilityBoundingSet": "",
        "StateDirectory": "amex-pipeline",
        "StateDirectoryMode": "0700",
    }.items():
        assert unit[key] == [value], key
    assert unit["ReadWritePaths"] == [
        "/opt/amex-pipeline/data /opt/amex-pipeline/transform/target",
        "-/var/lib/pipeline-status/amex",  # optional: pipeline-monitor's status folder
        "-/var/lib/pipeline-summary/amex",  # optional: pipeline-monitor's chart totals
        "-/var/lib/platform-export/amex",  # optional: the data platform's Parquet handoff
    ]
    assert unit["EnvironmentFile"] == [
        "/etc/amex-pipeline/settings.env",
        "/etc/amex-pipeline/secrets.env",
    ]


@pytest.mark.parametrize("service", SERVICES)
def test_services_are_capped_on_the_shared_pi(service):
    unit = _settings(DEPLOY / service)
    assert unit["MemoryMax"] == ["1G"] and int(unit["Nice"][0]) > 0


@pytest.mark.parametrize("path", [*SERVICES, *SCRIPTS, "settings.env"])
def test_nothing_touches_whoop_pipeline(path):
    """No whoop user, path or service outside comments."""
    lines = (DEPLOY / path).read_text().lower().splitlines()
    assert not [line for line in lines if "whoop" in line and not line.lstrip().startswith("#")]


def test_web_ui_listens_on_the_pi_only_and_not_on_whoops_port():
    [command] = _settings(DEPLOY / "amex-dagster-web.service")["ExecStart"]
    assert "--host 127.0.0.1" in command and "--port 3001" in command


def test_only_the_daemon_starts_at_boot():
    setup = (DEPLOY / "setup.sh").read_text()
    assert 'systemctl enable "$DAEMON.service"' in setup
    assert 'enable "$WEB' not in setup


def test_settings_hold_no_secrets():
    settings = _settings(DEPLOY / "settings.env")
    assert settings["AMEX_SOURCE"] == ["real"] and settings["PLAID_ENV"] == ["production"]
    assert settings["AMEX_TOKEN_FILE"] == ["/var/lib/amex-pipeline/access_token"]
    assert not [k for k in settings if "SECRET" in k or "CLIENT" in k]


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("script", SCRIPTS)
def test_scripts_parse_and_fail_fast(script):
    path = DEPLOY / script
    assert path.read_text().startswith("#!/usr/bin/env bash")
    assert "set -euo pipefail" in path.read_text()
    subprocess.run(["bash", "-n", str(path)], check=True)
