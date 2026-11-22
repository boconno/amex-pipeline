#!/usr/bin/env bash
# Update the Pi's code from a git bundle copied over from the Mac (see README.md), then
# re-run setup, which restarts the service:
#   sudo /opt/amex-pipeline/deploy/raspberry-pi/update.sh ~/amex-pipeline.bundle
set -euo pipefail

[[ $EUID -eq 0 ]] || { echo "error: run with sudo" >&2; exit 2; }
BUNDLE=${1:?usage: update.sh <path to amex-pipeline.bundle>}
git -C /opt/amex-pipeline bundle verify "$BUNDLE" >/dev/null
git -C /opt/amex-pipeline pull --ff-only "$BUNDLE" main
exec /opt/amex-pipeline/deploy/raspberry-pi/setup.sh
