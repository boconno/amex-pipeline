#!/usr/bin/env bash
# Set up (or update) amex-pipeline on a Raspberry Pi: 64-bit Raspberry Pi OS / Debian 13.
# Runs as root, so read it first. Safe to run again: update.sh runs it after pulling.
# It never touches whoop-pipeline's user, files or services.
#
#   sudo git clone ~/amex-pipeline.bundle /opt/amex-pipeline   (see README.md)
#   sudo /opt/amex-pipeline/deploy/raspberry-pi/setup.sh
#
# Layout it creates (see README.md in this folder):
#   /opt/amex-pipeline                    the code, owned by root: the service can't change it
#   /opt/amex-pipeline/data               your data, owned by the "amex" user, mode 0700
#   /var/lib/amex-pipeline/access_token   the Plaid access token, owned by "amex", mode 0600
#   /etc/amex-pipeline/secrets.env        Plaid client ID and secret, root-only (0600)
set -euo pipefail

APP=/opt/amex-pipeline
ETC=/etc/amex-pipeline
HERE="$APP/deploy/raspberry-pi"
SERVICE_USER=amex
UV_VERSION=0.13.5 # the version the project is developed with
DAEMON=amex-dagster-daemon
WEB=amex-dagster-web

[[ $EUID -eq 0 ]] || { echo "error: run with sudo" >&2; exit 2; }
[[ $(uname -m) == aarch64 ]] || { echo "error: needs a 64-bit OS (aarch64)" >&2; exit 2; }
[[ -f $APP/pyproject.toml ]] || { echo "error: clone the repo to $APP first" >&2; exit 2; }

echo "== packages"
apt-get install -y --no-install-recommends git curl ca-certificates python3

echo "== uv $UV_VERSION"
if [[ $(uv --version 2>/dev/null | awk '{print $2}') != "$UV_VERSION" ]]; then
  curl -LsSf "https://astral.sh/uv/$UV_VERSION/install.sh" |
    env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
fi

echo "== service user: $SERVICE_USER (no login shell, no home folder)"
if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --user-group --no-create-home \
    --home-dir /var/lib/amex-pipeline --shell /usr/sbin/nologin "$SERVICE_USER"
fi

echo "== code: owned by root, read-only for the service (data folders excluded)"
find "$APP" \( -path "$APP/data" -o -path "$APP/transform/target" \) -prune -o \
  -exec chown root:root {} + -exec chmod go-w {} +
(cd "$APP" && UV_PYTHON_DOWNLOADS=never uv sync --locked --no-dev)

echo "== data folders: owned by $SERVICE_USER, private"
for dir in "$APP/data" "$APP/data/raw" "$APP/data/labels" "$APP/data/state" \
  "$APP/transform/target"; do
  install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 "$dir"
done
RULES="$APP/data/labels/category_rules.csv"
if [[ ! -f $RULES ]]; then
  # A starting point with generic merchants only; edit it with: sudo -e <path>
  install -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0600 "$APP/sample_data/category_rules.csv" "$RULES"
  echo "   created $RULES from the sample rules: edit it for your merchants"
fi

echo "== settings and secrets"
install -d -o root -g root -m 0755 "$ETC"
install -o root -g root -m 0644 "$HERE/settings.env" "$ETC/settings.env"
if [[ ! -f $ETC/secrets.env ]]; then
  install -o root -g root -m 0600 /dev/null "$ETC/secrets.env"
  echo "   created an empty $ETC/secrets.env: add your Plaid credentials (see README)"
fi
chmod 0600 "$ETC/secrets.env"

echo "== services and the amex-run helper"
install -o root -g root -m 0755 "$HERE/amex-run" /usr/local/bin/amex-run
for service in "$DAEMON" "$WEB"; do
  install -o root -g root -m 0644 "$HERE/$service.service" "/etc/systemd/system/$service.service"
done
systemctl daemon-reload
# Only the daemon runs all the time; start the UI when you need it.
systemctl enable "$DAEMON.service"
systemctl restart "$DAEMON.service"
if systemctl is-active --quiet "$WEB.service"; then systemctl restart "$WEB.service"; fi

echo "== done"
systemctl --no-pager --lines=0 status "$DAEMON.service" || true
